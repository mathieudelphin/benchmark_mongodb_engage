#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEMO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
TF_DIR="${SCRIPT_DIR}/terraform"

DRY_RUN=false
AUTO_APPROVE=false
SKIP_DEPLOY=false
SSH_KEY_PATH="${SSH_KEY_PATH:-}"

usage() {
  cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Provision the same-region EC2 burst/presenter host via Terraform and deploy the demo container.

Options:
  --dry-run, --validate   Run offline syntax, Docker Compose, and Terraform validation checks
                          without requiring AWS credentials or calling 'terraform plan'.
  --auto-approve          Pass -auto-approve to 'terraform apply'.
  --ssh-key <path>        Path to SSH private key for remote upload/compose startup.
  --skip-deploy           Run Terraform apply only; skip SSH copy & remote docker compose up.
  -h, --help              Show this help message.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run|--validate)
      DRY_RUN=true
      shift
      ;;
    --auto-approve)
      AUTO_APPROVE=true
      shift
      ;;
    --skip-deploy)
      SKIP_DEPLOY=true
      shift
      ;;
    --ssh-key)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --ssh-key requires a file path argument." >&2
        exit 1
      fi
      SSH_KEY_PATH="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

run_offline_validation() {
  echo "==> [1/4] Checking shell script syntax (bash -n)..."
  local scripts=(
    "${SCRIPT_DIR}/launch.sh"
    "${SCRIPT_DIR}/teardown.sh"
    "${SCRIPT_DIR}/user_data.sh"
  )
  if [[ -f "${DEMO_DIR}/scripts/local_mongo.sh" ]]; then
    scripts+=("${DEMO_DIR}/scripts/local_mongo.sh")
  fi
  bash -n "${scripts[@]}"

  echo "==> [2/4] Validating Docker Compose definitions..."
  docker compose -f "${DEMO_DIR}/docker-compose.yml" config -q
  docker compose -f "${DEMO_DIR}/docker-compose.aws.yml" config -q

  echo "==> [3/4] Checking Terraform formatting (terraform fmt -check -recursive)..."
  terraform -chdir="${TF_DIR}" fmt -check -recursive

  echo "==> [4/4] Initializing (backend=false) & validating Terraform configuration..."
  terraform -chdir="${TF_DIR}" init -backend=false -input=false >/dev/null
  terraform -chdir="${TF_DIR}" validate

  echo "SUCCESS: All offline AWS, Terraform, Shell, and Docker Compose checks passed."
}

if [[ "${DRY_RUN}" == "true" ]]; then
  run_offline_validation
  exit 0
fi

for cmd in terraform ssh scp tar; do
  if ! command -v "${cmd}" >/dev/null 2>&1; then
    echo "ERROR: Required command '${cmd}' not found in PATH." >&2
    exit 1
  fi
done

if [[ ! -f "${TF_DIR}/terraform.tfvars" && -z "${TF_VAR_allowed_cidr:-}" ]]; then
  echo "ERROR: Set allowed_cidr in ${TF_DIR}/terraform.tfvars (copy from terraform.tfvars.example) or export TF_VAR_allowed_cidr." >&2
  exit 1
fi

if [[ ! -f "${DEMO_DIR}/.env" ]]; then
  echo "WARNING: ${DEMO_DIR}/.env not found. You will need to configure /opt/nexthink-demo/.env with your Atlas MONGODB_URI on the EC2 host." >&2
fi

echo "==> Initializing Terraform..."
terraform -chdir="${TF_DIR}" init -input=false

APPLY_ARGS=("-input=false")
if [[ "${AUTO_APPROVE}" == "true" ]]; then
  APPLY_ARGS+=("-auto-approve")
fi

echo "==> Applying Terraform infrastructure..."
terraform -chdir="${TF_DIR}" apply "${APPLY_ARGS[@]}"

PUBLIC_IP="$(terraform -chdir="${TF_DIR}" output -raw public_ip)"
PRESENTER_URL="$(terraform -chdir="${TF_DIR}" output -raw presenter_url)"
ATLAS_CIDR="$(terraform -chdir="${TF_DIR}" output -raw atlas_ip_allowlist_cidr)"

echo ""
echo "========================================================================"
echo "EC2 Host Provisioned:"
echo "  Public IP             : ${PUBLIC_IP}"
echo "  Presenter URL         : ${PRESENTER_URL}"
echo "  Atlas IP Allowlist    : ${ATLAS_CIDR}"
echo "========================================================================"

if [[ "${SKIP_DEPLOY}" == "true" ]]; then
  echo "Skipping SSH deployment (--skip-deploy set)."
  exit 0
fi

SSH_OPTS=(-o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)
if [[ -n "${SSH_KEY_PATH}" ]]; then
  SSH_OPTS+=(-i "${SSH_KEY_PATH}")
fi

echo "==> Waiting for SSH on ec2-user@${PUBLIC_IP}..."
for attempt in $(seq 1 30); do
  if ssh "${SSH_OPTS[@]}" "ec2-user@${PUBLIC_IP}" "true" >/dev/null 2>&1; then
    break
  fi
  if [[ "${attempt}" -eq 30 ]]; then
    echo "ERROR: Timed out waiting for SSH on ${PUBLIC_IP}. Verify key_name/allowed_cidr and re-run." >&2
    exit 1
  fi
  sleep 5
done

echo "==> Waiting for cloud-init / Docker Compose v2 readiness on ${PUBLIC_IP}..."
ssh "${SSH_OPTS[@]}" "ec2-user@${PUBLIC_IP}" \
  "cloud-init status --wait >/dev/null 2>&1 || true; sudo systemctl is-active --quiet docker && docker compose version >/dev/null"

TAR_BUNDLE="$(mktemp "${TMPDIR:-/tmp}/nexthink-demo-XXXXXX.tar.gz")"
cleanup_bundle() {
  rm -f "${TAR_BUNDLE}"
}
trap cleanup_bundle EXIT

echo "==> Packaging ${DEMO_DIR} for upload..."
tar -C "${DEMO_DIR}" \
  --exclude=".venv" \
  --exclude=".local_mongo" \
  --exclude=".git" \
  --exclude="__pycache__" \
  --exclude="*.pyc" \
  --exclude="aws/terraform/.terraform" \
  --exclude="aws/terraform/*.tfstate*" \
  --exclude="aws/terraform/terraform.tfvars" \
  -czf "${TAR_BUNDLE}" .

echo "==> Uploading demo bundle to /opt/nexthink-demo/..."
scp "${SSH_OPTS[@]}" "${TAR_BUNDLE}" "ec2-user@${PUBLIC_IP}:/tmp/nexthink-demo.tar.gz"
if [[ -f "${DEMO_DIR}/.env" ]]; then
  scp "${SSH_OPTS[@]}" "${DEMO_DIR}/.env" "ec2-user@${PUBLIC_IP}:/opt/nexthink-demo/.env"
fi

echo "==> Extracting bundle and starting docker-compose.aws.yml..."
ssh "${SSH_OPTS[@]}" "ec2-user@${PUBLIC_IP}" bash -s <<'REMOTE_EOF'
set -euo pipefail
mkdir -p /opt/nexthink-demo
tar -xzf /tmp/nexthink-demo.tar.gz -C /opt/nexthink-demo
rm -f /tmp/nexthink-demo.tar.gz
cd /opt/nexthink-demo
chmod 600 .env 2>/dev/null || true
docker compose -f docker-compose.aws.yml up -d --build
docker compose -f docker-compose.aws.yml ps
REMOTE_EOF

echo ""
echo "========================================================================"
echo "Deployment complete!"
echo "1. Add ${ATLAS_CIDR} to your MongoDB Atlas Project IP Access List (or use PrivateLink/VPC Peering)."
echo "2. Open Presenter UI: ${PRESENTER_URL}"
echo "========================================================================"
