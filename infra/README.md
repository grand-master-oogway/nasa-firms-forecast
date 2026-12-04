# Infrastructure (Terraform, GCP)

```
modules/storage   raw/bronze/silver/gold/artifacts buckets (uniform access, public access blocked)
modules/iam       one service account per component, least-privilege bucket roles; the ingestion account (Dagster VM) may impersonate the silver account
modules/bigquery  BigLake external tables over bronze and silver (datasets dev_bronze, dev_silver; no data copied)
modules/secrets   Secret Manager container for the FIRMS MAP_KEY (value added manually)
modules/network   VPC, subnet, Cloud Router + Cloud NAT, IAP-only firewall
modules/deploy_access  lets the GitHub deploy account reach the VM over IAP (OS Login with sudo)
modules/github_oidc  Workload Identity Federation so GitHub Actions can deploy without keys
modules/vm        Dagster VM (no external IP, runs as the ingestion service account)
envs/dev          dev environment (separate state); prod to be added the same way
```

Changes are applied by CI: a pull request shows `terraform plan` (read-only account); after the merge to `main`, the `apply` job
plans again and applies automatically, with no approval step. **Review the plan on the pull request before merging: it is the only
check.** The job uses the `apply` service account, which only main-branch runs can impersonate. Local `apply` is only for the bootstrap
below.

## Enabling CI apply (once)
1. Apply locally once, so the apply account and its bindings exist: `terraform plan` / `terraform apply` in `envs/dev`.
2. Add repository variable `APPLY_SERVICE_ACCOUNT` from `terraform output github_variables`.
3. Optional: in the GitHub environment `dev-infra` (Settings > Environments), limit deployment branches to `main`. Adding required
   reviewers turns on an approval step before every apply, if the GitHub plan offers it.

Until `APPLY_SERVICE_ACCOUNT` is set, the `apply` job is skipped.

## One-time bootstrap (manual)
1. `gcloud auth login && gcloud auth application-default login`
2. Create a state bucket (versioned): `gcloud storage buckets create gs://<state-bucket> --location=europe-west1 --uniform-bucket-level-access && gcloud storage buckets update gs://<state-bucket> --versioning`
3. `cd envs/dev && terraform init -backend-config="bucket=<state-bucket>"`
4. `terraform plan -var project_id=<project>` then, after review, `terraform apply`.
5. Add the key: `printf '%s' "$MAP_KEY" | gcloud secrets versions add firms-ua-dev-map-key --data-file=-`

## GitHub Actions to GCP (Workload Identity Federation, no JSON keys)
Create a pool/provider bound to this repo and a service account for CI with plan-level roles
(`roles/viewer` plus read on the state bucket). Then set repository **variables**:
`WIF_PROVIDER`, `WIF_SERVICE_ACCOUNT`, `TF_STATE_BUCKET`, `GCP_PROJECT_ID`.
Until `WIF_PROVIDER` is set, the `plan` job is skipped; `validate` (fmt, validate, tflint) always runs.

## MLflow and the training VM

The MLflow tracking server runs on the Dagster VM (systemd `mlflow-server`, installed by `deploy/vm/setup.sh`):
SQLite store in `/var/lib/firms-ua/mlflow`, artifacts proxied to `gs://firms-ua-dev-artifacts/mlflow`, a daily store
backup to `mlflow-backup/`. Port 5000 is open only to the IAP range and to VMs tagged `firms-training`.

From the laptop:

```
gcloud compute start-iap-tunnel firms-ua-dev-dagster 5000 --local-host-port=localhost:5000 --zone europe-west1-b
export MLFLOW_TRACKING_URI=http://localhost:5000      # UI: http://localhost:5000
```

The training VM (`firms-ua-dev-train`, Spot `n2-highmem-16`, module `train_vm`) is created stopped; Terraform does not
start or stop it afterwards. One experiment session:

```
gcloud compute instances start firms-ua-dev-train --zone europe-west1-b
uv build --wheel && gcloud compute scp dist/firms_ua-*.whl firms-ua-dev-train:~/ --zone europe-west1-b --tunnel-through-iap
gcloud compute ssh firms-ua-dev-train --zone europe-west1-b --tunnel-through-iap
  sudo firms-ua-train-install ~/firms_ua-*.whl
  GIT_SHA=<commit> nohup firms-ua backtest --snapshot <id> > backtest.log 2>&1 &
gcloud compute instances stop firms-ua-dev-train --zone europe-west1-b   # when done: Spot is roughly 0.3 USD/h while running
```

A Spot preemption stops the VM (disk kept); start it again and rerun.

## Web map (Cloud Run behind IAP)

Module `map`: Artifact Registry repository `firms-ua-dev-web`, Cloud Run service `firms-ua-dev-map` (scales to zero,
runs as `firms-ua-dev-map`, which reads only `latest/` of the serving bucket) with IAP enabled; the IAP service agent is
its only invoker. `.github/workflows/map.yml` builds `web/map/` and rolls it out on every change. Address:
`terraform output map_url`.

Who may open it is granted by hand, so no personal address lands in this public repository or its plan logs:

```
gcloud iap web add-iam-policy-binding --resource-type=cloud-run --service=firms-ua-dev-map --region=europe-west1   --member=user:<you@gmail.com> --role=roles/iap.httpsResourceAccessor
```

The project has no Google Cloud organization, so IAP needs a **custom OAuth client** (Google-managed clients serve
organization users only; without one IAP answers "Empty Google Account OAuth client ID(s)/secret(s)"). Once, by hand,
so the secret never enters Terraform state or CI logs:

1. Console > Google Auth Platform > Branding > Get started: app name `FIRMS-UA map`, your support email, audience
   **External**, contact email > Create. Then Audience > Test users > add the accounts that may open the map (in
   "Testing" status nobody else can sign in).
2. APIs & Services > Credentials > Create credentials > OAuth client ID > **Web application** > Create. Copy the
   client ID, add the authorized redirect URI
   `https://iap.googleapis.com/v1/oauth/clientIds/<CLIENT_ID>:handleRedirect`, Save, and download the JSON.
3. In your own terminal:

   ```
   cat > iap-oauth.yaml <<'YAML'
   accessSettings:
     oauthSettings:
       clientId: <CLIENT_ID>
       clientSecret: <CLIENT_SECRET>
   YAML
   gcloud iap settings set iap-oauth.yaml --project=nasa-firms --resource-type=cloud-run      --region=europe-west1 --service=firms-ua-dev-map
   rm iap-oauth.yaml
   ```

See [Use custom OAuth clients with IAP](https://docs.cloud.google.com/iap/docs/custom-oauth-configuration).
