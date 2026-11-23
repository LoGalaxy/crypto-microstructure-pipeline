#!/usr/bin/env bash
# Prepare a fresh Ubuntu 22.04 / 24.04 VM (x86_64 or arm64) to run the pipeline exactly as on
# the laptop: Docker + Compose, Java 17, uv, Python 3.11, the repository, its venv, the stack
# (Kafka, TimescaleDB, Grafana), the topics and the SQL schema. Safe to run again.
#
# Run it on the VM as a normal user with sudo rights, connected with SSH agent forwarding
# (ssh -A) so that the private repository can be cloned with your GitHub key:
#   bash bootstrap.sh
# Environment (all optional):
#   REPO_URL   git URL of the repository (default: the group repository over SSH)
#   REPO_DIR   where to clone it (default: ~/crypto-microstructure-pipeline)
#   FETCH_DATA 1 = rebuild the Parquet dataset from Binance on the VM (default 0: copy it
#              from the laptop with rsync, see infra/cloud/README.md)
set -euo pipefail

REPO_URL="${REPO_URL:-git@github.com:LoGalaxy/crypto-microstructure-pipeline.git}"
REPO_DIR="${REPO_DIR:-$HOME/crypto-microstructure-pipeline}"
FETCH_DATA="${FETCH_DATA:-0}"

step() { echo; echo "== $*"; }

step "1. system packages (git, Java 17, build tools)"
sudo apt-get update -q
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -q \
  ca-certificates curl git gnupg rsync unzip openjdk-17-jre-headless

step "2. Docker Engine and the Compose plugin (official Docker repository)"
if ! command -v docker > /dev/null; then
  sudo install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg \
    | sudo gpg --dearmor --yes -o /etc/apt/keyrings/docker.gpg
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" \
    | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
  sudo apt-get update -q
  sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -q \
    docker-ce docker-ce-cli containerd.io docker-compose-plugin
fi
sudo usermod -aG docker "$USER"   # effective at the next login; `sg docker` is used below

step "3. uv and Python 3.11"
if ! command -v uv > /dev/null && [ ! -x "$HOME/.local/bin/uv" ]; then
  curl -LsSf https://astral.sh/uv/install.sh | sh
fi
export PATH="$HOME/.local/bin:$PATH"
uv python install 3.11

step "4. repository"
mkdir -p "$HOME/.ssh"
ssh-keygen -F github.com > /dev/null || ssh-keyscan -t ed25519 github.com >> "$HOME/.ssh/known_hosts"
if [ ! -d "$REPO_DIR/.git" ]; then
  git clone "$REPO_URL" "$REPO_DIR"
else
  git -C "$REPO_DIR" pull --ff-only
fi
cd "$REPO_DIR"

step "5. virtual environment"
[ -d .venv ] || uv venv --python 3.11 .venv
uv pip install --python .venv/bin/python -r requirements.txt

step "6. stack, topics and schema"
sg docker -c "docker compose -f infra/docker-compose.yml up -d"
for _ in $(seq 1 60); do
  sg docker -c "docker exec timescaledb pg_isready -U pipeline -d market" > /dev/null 2>&1 && break
  sleep 2
done
for _ in $(seq 1 60); do
  sg docker -c "docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list" \
    > /dev/null 2>&1 && break
  sleep 2
done
sg docker -c "./infra/create_topics.sh"
sg docker -c "./infra/apply_sql.sh"
sg docker -c "./infra/check_services.sh"

if [ "$FETCH_DATA" = "1" ]; then
  step "7. dataset from Binance (BTCUSDT + ETHUSDT 2026-08-01..2026-11-01, 8 symbols on 2026-11-01)"
  .venv/bin/python ingest/build_dataset.py --symbols BTCUSDT ETHUSDT \
    --start 2026-08-01 --end 2026-11-01 --delete-raw
  .venv/bin/python ingest/build_dataset.py --symbols SOLUSDT BNBUSDT XRPUSDT DOGEUSDT \
    ADAUSDT LINKUSDT --start 2026-11-01 --end 2026-11-01 --delete-raw
fi

step "8. tests"
.venv/bin/python -m pytest -q

step "done"
echo "Machine: $(nproc) vCPU, $(free -g | awk '/^Mem:/ {print $2}') GB RAM, $(df -h "$REPO_DIR" | awk 'NR == 2 {print $4}') free"
echo "Log out and back in (docker group), then: cd $REPO_DIR && source .venv/bin/activate"
