#!/usr/bin/env bash
set -euo pipefail

# Bootstrap Amazon Linux 2023 EC2 instance for Nexthink Engage / Spark MongoDB Atlas Demo
export PATH="/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin:${PATH}"

APP_DIR="/opt/nexthink-demo"
DOCKER_PLUGINS_DIR="/usr/local/lib/docker/cli-plugins"

echo "[user_data] Installing Docker, Python 3, and utilities on Amazon Linux 2023..."
dnf update -y
dnf install -y docker python3 python3-pip tar gzip jq

systemctl enable --now docker
usermod -aG docker ec2-user || true

# Install Docker Compose v2 plugin (try AL2023 package first, fall back to official GitHub release if unavailable)
mkdir -p "${DOCKER_PLUGINS_DIR}"
if ! docker compose version >/dev/null 2>&1; then
  if dnf install -y docker-compose-plugin >/dev/null 2>&1; then
    echo "[user_data] Installed docker-compose-plugin via dnf."
  else
    ARCH="$(uname -m)"
    COMPOSE_VERSION="v2.32.4"
    echo "[user_data] Downloading Docker Compose ${COMPOSE_VERSION} (${ARCH})..."
    curl -fsSL "https://github.com/docker/compose/releases/download/${COMPOSE_VERSION}/docker-compose-linux-${ARCH}" \
      -o "${DOCKER_PLUGINS_DIR}/docker-compose"
    chmod +x "${DOCKER_PLUGINS_DIR}/docker-compose"
  fi
fi

docker --version
docker compose version

echo "[user_data] Preparing ${APP_DIR}..."
mkdir -p "${APP_DIR}"
chown -R ec2-user:ec2-user "${APP_DIR}"
chmod 0750 "${APP_DIR}"

cat >"${APP_DIR}/.env.example" <<'EOF'
# Copy to /opt/nexthink-demo/.env (or deploy via demo/aws/launch.sh)
# Never commit real credentials or secrets.
MONGODB_URI=mongodb+srv://<USERNAME>:<PASSWORD>@<CLUSTER_HOST>/?retryWrites=true&w=majority&appName=nexthink-engage-demo
DEMO_DB=engage_campaigns_demo
EOF
chown ec2-user:ec2-user "${APP_DIR}/.env.example"
chmod 0640 "${APP_DIR}/.env.example"

cat >/etc/systemd/system/nexthink-demo.service <<'EOF'
[Unit]
Description=Nexthink Engage / Spark MongoDB Atlas Demo Container
After=docker.service network-online.target
Requires=docker.service
ConditionPathExists=/opt/nexthink-demo/docker-compose.aws.yml

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=/opt/nexthink-demo
ExecStart=/usr/bin/docker compose -f /opt/nexthink-demo/docker-compose.aws.yml up -d --build
ExecStop=/usr/bin/docker compose -f /opt/nexthink-demo/docker-compose.aws.yml down
TimeoutStartSec=600

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable nexthink-demo.service

echo "[user_data] Bootstrap complete."
