locals {
  # component -> description
  components = {
    ingestion = "FIRMS ingestion: fetch to raw, then raw to bronze"
    deploy    = "CI/CD: pushes container images from GitHub Actions"
    plan      = "CI: terraform plan (read-only) from GitHub Actions"
    apply     = "CI: terraform apply from GitHub Actions (main branch only)"
    silver    = "Bronze to silver transform"
    gold      = "Gold feature build"
    training  = "Model training (reads gold, writes MLflow artifacts)"
    serving   = "Daily forecast (reads gold, writes serving)"
    map       = "Web map on Cloud Run (reads latest/ of serving)"
  }
}

resource "google_service_account" "component" {
  for_each = local.components

  project      = var.project_id
  account_id   = "${var.project_name}-${var.env}-${each.key}"
  display_name = each.value
}

# Least-privilege matrix. objectCreator = create only (no overwrite, no delete).
# Ingestion: create + read in raw (reads raw objects and its own ingestion log), create-only in bronze.
# It cannot delete or overwrite anything; writes also use an if-generation-match=0 precondition in code.
resource "google_storage_bucket_iam_member" "ingestion_raw_create" {
  bucket = var.buckets["raw"]
  role   = "roles/storage.objectCreator"
  member = google_service_account.component["ingestion"].member
}

resource "google_storage_bucket_iam_member" "ingestion_raw_read" {
  bucket = var.buckets["raw"]
  role   = "roles/storage.objectViewer"
  member = google_service_account.component["ingestion"].member
}

resource "google_storage_bucket_iam_member" "ingestion_bronze_create" {
  bucket = var.buckets["bronze"]
  role   = "roles/storage.objectCreator"
  member = google_service_account.component["ingestion"].member
}

# Silver transform: read bronze, full object control on silver (partitions are rewritten).
resource "google_storage_bucket_iam_member" "silver_read_bronze" {
  bucket = var.buckets["bronze"]
  role   = "roles/storage.objectViewer"
  member = google_service_account.component["silver"].member
}

resource "google_storage_bucket_iam_member" "silver_write_silver" {
  bucket = var.buckets["silver"]
  role   = "roles/storage.objectAdmin"
  member = google_service_account.component["silver"].member
}

# The Dagster VM runs as the ingestion account; its silver assets impersonate the silver account instead of widening
# the ingestion account's own rights, so each stage keeps its least-privilege set.
resource "google_service_account_iam_member" "ingestion_impersonates_silver" {
  service_account_id = google_service_account.component["silver"].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = google_service_account.component["ingestion"].member
}

# Gold build: read silver and the raw ingestion log (satellite coverage), read and create in gold. Base tables
# (grid, coverage, cell-day) replace whole partitions, so delete is granted on their folders only; panel snapshots
# (`features/`) stay create-only (immutable).
resource "google_storage_bucket_iam_member" "gold_read_silver" {
  bucket = var.buckets["silver"]
  role   = "roles/storage.objectViewer"
  member = google_service_account.component["gold"].member
}

resource "google_storage_bucket_iam_member" "gold_read_raw" {
  bucket = var.buckets["raw"]
  role   = "roles/storage.objectViewer"
  member = google_service_account.component["gold"].member
}

resource "google_storage_bucket_iam_member" "gold_write_gold" {
  bucket = var.buckets["gold"]
  role   = "roles/storage.objectCreator"
  member = google_service_account.component["gold"].member
}

resource "google_storage_bucket_iam_member" "gold_read_gold" {
  bucket = var.buckets["gold"]
  role   = "roles/storage.objectViewer"
  member = google_service_account.component["gold"].member
}

resource "google_storage_bucket_iam_member" "gold_replace_base_tables" {
  bucket = var.buckets["gold"]
  role   = "roles/storage.objectAdmin"
  member = google_service_account.component["gold"].member

  condition {
    title       = "gold-base-tables"
    description = "Delete only in the base tables that replace partitions; snapshots stay immutable."
    expression = join(" || ", [
      for folder in ["grid_cells/", "satellite_day_coverage/", "cell_day/", "norm/", "features_daily/"] :
      "resource.name.startsWith(\"projects/_/buckets/${var.buckets["gold"]}/objects/${folder}\")"
    ])
  }
}

resource "google_service_account_iam_member" "ingestion_impersonates_gold" {
  service_account_id = google_service_account.component["gold"].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = google_service_account.component["ingestion"].member
}

# Serving: read gold (daily features), full object control on serving (a re-issued day and `latest/` are replaced).
# The Dagster VM acts as it for the forecast step; models come through the MLflow server, not from the bucket.
resource "google_storage_bucket_iam_member" "serving_read_gold" {
  bucket = var.buckets["gold"]
  role   = "roles/storage.objectViewer"
  member = google_service_account.component["serving"].member
}

resource "google_storage_bucket_iam_member" "serving_write_serving" {
  bucket = var.buckets["serving"]
  role   = "roles/storage.objectAdmin"
  member = google_service_account.component["serving"].member
}

resource "google_service_account_iam_member" "ingestion_impersonates_serving" {
  service_account_id = google_service_account.component["serving"].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = google_service_account.component["ingestion"].member
}

# Map: read the newest forecast only (`latest/` of serving); it never lists the bucket or sees older days.
resource "google_storage_bucket_iam_member" "map_read_latest" {
  bucket = var.buckets["serving"]
  role   = "roles/storage.objectViewer"
  member = google_service_account.component["map"].member

  condition {
    title       = "serving-latest"
    description = "The web map reads latest/ only."
    expression  = "resource.name.startsWith(\"projects/_/buckets/${var.buckets["serving"]}/objects/latest/\")"
  }
}

# Training: read gold, write MLflow artifacts.
resource "google_storage_bucket_iam_member" "training_read_gold" {
  bucket = var.buckets["gold"]
  role   = "roles/storage.objectViewer"
  member = google_service_account.component["training"].member
}

resource "google_storage_bucket_iam_member" "training_write_artifacts" {
  bucket = var.buckets["artifacts"]
  role   = "roles/storage.objectAdmin"
  member = google_service_account.component["training"].member
}

# Optional human analyst read access.
resource "google_storage_bucket_iam_member" "analyst_read" {
  for_each = {
    for pair in setproduct(var.analyst_members, keys(var.buckets)) :
    "${pair[0]}|${pair[1]}" => pair
  }

  bucket = var.buckets[each.value[1]]
  role   = "roles/storage.objectViewer"
  member = each.value[0]
}

# The MLflow tracking server runs on the Dagster VM (as the ingestion account) and proxies artifacts: it reads and
# writes objects under `mlflow/` and adds dated store backups under `mlflow-backup/`. Listing is checked against the
# bucket, so the bucket itself is in the condition (list only; object access stays limited to the prefix).
resource "google_storage_bucket_iam_member" "ingestion_mlflow_artifacts" {
  bucket = var.buckets["artifacts"]
  role   = "roles/storage.objectAdmin"
  member = google_service_account.component["ingestion"].member

  condition {
    title       = "mlflow-artifacts"
    description = "MLflow server: artifacts under mlflow/ only."
    expression  = "resource.type == \"storage.googleapis.com/Bucket\" || resource.name.startsWith(\"projects/_/buckets/${var.buckets["artifacts"]}/objects/mlflow/\")"
  }
}

resource "google_storage_bucket_iam_member" "ingestion_mlflow_backup" {
  bucket = var.buckets["artifacts"]
  role   = "roles/storage.objectCreator"
  member = google_service_account.component["ingestion"].member

  condition {
    title       = "mlflow-backup"
    description = "MLflow store backups: create only, under mlflow-backup/."
    expression  = "resource.name.startsWith(\"projects/_/buckets/${var.buckets["artifacts"]}/objects/mlflow-backup/\")"
  }
}
