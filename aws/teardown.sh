#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TF_DIR="${SCRIPT_DIR}/terraform"

DRY_RUN=false
AUTO_APPROVE=false

usage() {
  cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Tear down the AWS demo EC2 host and VPC resources provisioned by launch.sh.

Options:
  --dry-run, --validate   Run offline shell and Terraform validation checks
                          without requiring AWS credentials or calling 'terraform plan'.
  --auto-approve          Pass -auto-approve to 'terraform destroy'.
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

if [[ "${DRY_RUN}" == "true" ]]; then
  echo "==> [1/3] Checking shell syntax (bash -n)..."
  bash -n "${SCRIPT_DIR}/teardown.sh" "${SCRIPT_DIR}/launch.sh" "${SCRIPT_DIR}/user_data.sh"
  echo "==> [2/3] Checking Terraform formatting..."
  terraform -chdir="${TF_DIR}" fmt -check -recursive
  echo "==> [3/3] Initializing (backend=false) & validating Terraform..."
  terraform -chdir="${TF_DIR}" init -backend=false -input=false >/dev/null
  terraform -chdir="${TF_DIR}" validate
  echo "SUCCESS: Teardown dry-run validation passed."
  exit 0
fi

if ! command -v terraform >/dev/null 2>&1; then
  echo "ERROR: terraform is required in PATH." >&2
  exit 1
fi

DESTROY_ARGS=("-input=false")
if [[ "${AUTO_APPROVE}" == "true" ]]; then
  DESTROY_ARGS+=("-auto-approve")
fi

echo "==> Destroying Terraform-managed demo infrastructure..."
terraform -chdir="${TF_DIR}" init -input=false >/dev/null
terraform -chdir="${TF_DIR}" destroy "${DESTROY_ARGS[@]}"

echo ""
echo "Teardown complete. Remember to remove the temporary /32 IP from your MongoDB Atlas Project IP Access List."
