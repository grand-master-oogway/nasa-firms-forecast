#!/bin/bash
# Install a built wheel on the Dagster VM and (re)configure Dagster. Run by the deploy workflow as root; safe to repeat.
#
#   sudo bash setup.sh <wheel> <storage_root> <gcp_project> <map_key_secret> <silver_service_account> <gold_service_account> <serving_service_account> <git_sha>
#
# The silver, gold and serving assets impersonate their service accounts (the VM's own account cannot read bronze or
# write the later layers). <git_sha> is recorded in gold snapshot ids (GIT_SHA). The package is installed with the
# `serve` extra (scikit-learn, LightGBM, MLflow client) so the forecast step can load the champion models.
#
# Needs the base set up by the VM startup script (uv, /opt/firms-ua/venv, /usr/local/sbin/firms-ua-install).
# Writes:
#   /etc/firms-ua/env              pipeline settings for the Dagster services (identifiers only; the MAP_KEY stays in Secret Manager)
#   /var/lib/firms-ua/dagster      DAGSTER_HOME: dagster.yaml and the SQLite metadata (runs, events, schedule state)
#   dagster-webserver / dagster-daemon   systemd services; the UI listens on 127.0.0.1:3000 only (reach it through an IAP tunnel)
#   /opt/mlflow/venv               MLflow tracking server in its own environment (pinned, independent of the pipeline)
#   /var/lib/firms-ua/mlflow       its SQLite store (runs, params, metrics, model registry)
#   mlflow-server                  systemd service on port 5000 (all interfaces; the firewall admits only the IAP range and
#                                  the training VM). Artifacts are proxied to gs://<project>-<env>-artifacts/mlflow, so
#                                  clients need no bucket access.
#   mlflow-backup.timer            daily copy of the SQLite store to gs://<project>-<env>-artifacts/mlflow-backup/
set -euo pipefail

if [ "$#" -ne 8 ]; then
  echo "usage: setup.sh <wheel> <storage_root> <gcp_project> <map_key_secret> <silver_service_account> <gold_service_account> <serving_service_account> <git_sha>" >&2
  exit 2
fi
wheel=$1 storage_root=$2 gcp_project=$3 map_key_secret=$4 silver_service_account=$5 gold_service_account=$6 serving_service_account=$7 git_sha=$8
venv=/opt/firms-ua/venv
dagster_home=/var/lib/firms-ua/dagster
mlflow_venv=/opt/mlflow/venv
mlflow_home=/var/lib/firms-ua/mlflow
mlflow_version=3.18.0
artifacts_bucket=${storage_root#gs://}-artifacts
module=firms_ua.orchestration.definitions

if [ ! -x /usr/local/sbin/firms-ua-install ]; then
  echo "the VM startup script has not run yet (no firms-ua-install)" >&2
  exit 1
fi
# LightGBM (serve extra) needs the OpenMP runtime, which the Debian image does not ship.
if ! dpkg -s libgomp1 >/dev/null 2>&1; then
  DEBIAN_FRONTEND=noninteractive apt-get update -y
  DEBIAN_FRONTEND=noninteractive apt-get install -y libgomp1
fi
/usr/local/sbin/firms-ua-install "$wheel[serve]"

install -d -m 755 /etc/firms-ua
cat >/etc/firms-ua/env <<ENV
FIRMS_STORAGE_ROOT=$storage_root
FIRMS_GCP_PROJECT=$gcp_project
FIRMS_MAP_KEY_SECRET=$map_key_secret
# Alert e-mail settings: the secret next to the MAP_KEY (firms-ua-<env>-alert-smtp); alerts only log until it has a value.
FIRMS_ALERT_SMTP_SECRET=${map_key_secret%-map-key}-alert-smtp
FIRMS_SILVER_SERVICE_ACCOUNT=$silver_service_account
FIRMS_GOLD_SERVICE_ACCOUNT=$gold_service_account
FIRMS_SERVING_SERVICE_ACCOUNT=$serving_service_account
MLFLOW_TRACKING_URI=http://127.0.0.1:5000
GIT_SHA=$git_sha
ENV
chmod 644 /etc/firms-ua/env

if ! id firms-ua >/dev/null 2>&1; then
  useradd --system --home-dir /var/lib/firms-ua --shell /usr/sbin/nologin firms-ua
fi
install -d -o firms-ua -g firms-ua -m 750 /var/lib/firms-ua "$dagster_home"
cat >"$dagster_home/dagster.yaml" <<'YAML'
# Metadata (runs, event logs, schedule state) uses the default SQLite storage in this folder.
telemetry:
  enabled: false
concurrency:
  runs:
    max_concurrent_runs: 2
  pools:
    # Every pool without its own limit, including `firms_api` (the FIRMS ingestion asset), runs one step at a time,
    # so a single process spends the MAP_KEY budget and its client-side throttle stays accurate.
    default_limit: 1
YAML
chown firms-ua:firms-ua "$dagster_home/dagster.yaml"

write_unit() {
  local name=$1 description=$2 exec_start=$3
  cat >"/etc/systemd/system/$name.service" <<UNIT
[Unit]
Description=$description
After=network-online.target
Wants=network-online.target

[Service]
User=firms-ua
Environment=DAGSTER_HOME=$dagster_home
EnvironmentFile=/etc/firms-ua/env
WorkingDirectory=$dagster_home
ExecStart=$exec_start
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
UNIT
}
write_unit dagster-webserver "Dagster UI (firms-ua)" "$venv/bin/dagster-webserver --host 127.0.0.1 --port 3000 -m $module"
write_unit dagster-daemon "Dagster daemon: schedules, run queue, backfills (firms-ua)" "$venv/bin/dagster-daemon run -m $module"

# Swap as a safety net: a memory spike slows the VM down instead of freezing it (on 2026-12-04 the 4 GB VM thrashed for
# hours with no swap: journald and SSH timed out until a reset).
if ! swapon --show | grep -q /swapfile; then
  [ -f /swapfile ] || { fallocate -l 2G /swapfile && chmod 600 /swapfile && mkswap /swapfile >/dev/null; }
  swapon /swapfile
  grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap sw 0 0' >>/etc/fstab
fi

# MLflow tracking server: its own pinned environment, one worker.
export UV_PYTHON_INSTALL_DIR=/opt/uv-python
if [ ! -x "$mlflow_venv/bin/python" ]; then
  uv venv --python 3.14 "$mlflow_venv"
fi
uv pip install --quiet --python "$mlflow_venv/bin/python" "mlflow==$mlflow_version" google-cloud-storage
chmod -R a+rX /opt/mlflow
install -d -o firms-ua -g firms-ua -m 750 "$mlflow_home"
cat >/etc/systemd/system/mlflow-server.service <<UNIT
[Unit]
Description=MLflow tracking server (firms-ua)
After=network-online.target
Wants=network-online.target

[Service]
User=firms-ua
# MLflow 3 starts a job runner and a 5-worker task queue by default (server-side scoring and evaluation jobs). The
# pipeline does not use them, and they cost about 0.5 GB on this VM.
Environment=MLFLOW_SERVER_ENABLE_JOB_EXECUTION=false
WorkingDirectory=$mlflow_home
ExecStart=$mlflow_venv/bin/mlflow server --host 0.0.0.0 --port 5000 --workers 1 \
  --backend-store-uri sqlite:///$mlflow_home/mlflow.db \
  --serve-artifacts --artifacts-destination gs://$artifacts_bucket/mlflow
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
UNIT

# Daily backup: SQLite's online backup API (consistent while the server writes), then upload under a dated name.
cat >/usr/local/sbin/mlflow-backup <<SCRIPT
#!$mlflow_venv/bin/python
import datetime, sqlite3
from google.cloud import storage
src, dst = sqlite3.connect("$mlflow_home/mlflow.db"), sqlite3.connect("$mlflow_home/backup.db")
src.backup(dst)
dst.close(); src.close()
name = f"mlflow-backup/mlflow-{datetime.datetime.now(datetime.UTC):%Y%m%d}.db"
storage.Client().bucket("$artifacts_bucket").blob(name).upload_from_filename("$mlflow_home/backup.db")
print("uploaded", name)
SCRIPT
chmod 755 /usr/local/sbin/mlflow-backup
cat >/etc/systemd/system/mlflow-backup.service <<UNIT
[Unit]
Description=Copy the MLflow SQLite store to the artifacts bucket (firms-ua)

[Service]
Type=oneshot
User=firms-ua
ExecStart=/usr/local/sbin/mlflow-backup
UNIT
cat >/etc/systemd/system/mlflow-backup.timer <<UNIT
[Unit]
Description=Daily MLflow store backup (firms-ua)

[Timer]
OnCalendar=*-*-* 03:30:00 UTC
Persistent=true

[Install]
WantedBy=timers.target
UNIT

systemctl daemon-reload
systemctl enable dagster-webserver dagster-daemon mlflow-server
systemctl enable --now mlflow-backup.timer
systemctl restart mlflow-server
# Load the new code. Runs in progress are interrupted; launch them again (days already fetched are skipped).
systemctl restart dagster-webserver dagster-daemon
sleep 5
systemctl is-active --quiet dagster-webserver dagster-daemon mlflow-server || {
  journalctl -u dagster-webserver -u dagster-daemon -u mlflow-server -n 50 --no-pager >&2
  exit 1
}
echo "installed $(basename "$wheel"); dagster-webserver, dagster-daemon and mlflow-server are running"
