# The forecast map: a container image in Artifact Registry, served by Cloud Run behind IAP.
# Terraform owns the service and its access; the image is rolled out by .github/workflows/map.yml.

locals {
  name          = "${var.project_name}-${var.env}-map"
  repository    = "${var.project_name}-${var.env}-web"
  iap_agent     = "serviceAccount:service-${var.project_number}@gcp-sa-iap.iam.gserviceaccount.com"
  initial_image = "us-docker.pkg.dev/cloudrun/container/hello" # replaced by the first deploy
}

resource "google_artifact_registry_repository" "web" {
  project       = var.project_id
  location      = var.region
  repository_id = local.repository
  format        = "DOCKER"
  description   = "Images of the web map"
  labels        = var.labels

  cleanup_policies {
    id     = "keep-last-10"
    action = "KEEP"
    most_recent_versions {
      keep_count = 10
    }
  }

  cleanup_policies {
    id     = "delete-older"
    action = "DELETE"
    condition {
      older_than = "2592000s" # 30 days; the 10 newest are kept by the rule above
    }
  }
}

resource "google_cloud_run_v2_service" "map" {
  provider = google-beta

  project             = var.project_id
  name                = local.name
  location            = var.region
  ingress             = "INGRESS_TRAFFIC_ALL" # IAP sits in front of the service's own URL
  iap_enabled         = true
  deletion_protection = false
  labels              = var.labels

  template {
    service_account                  = var.service_account_email
    max_instance_request_concurrency = 40
    timeout                          = "30s"

    scaling {
      min_instance_count = 0 # costs nothing while nobody looks
      max_instance_count = 2
    }

    containers {
      image = local.initial_image

      env {
        name  = "SERVING_BUCKET"
        value = var.serving_bucket
      }

      resources {
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
        cpu_idle = true
      }

      startup_probe {
        http_get {
          path = "/healthz"
        }
      }
    }
  }

  lifecycle {
    # The deploy workflow sets the image; gcloud also stamps client fields. The API fills in a service-level
    # `scaling` block (min 0) that would otherwise show as a change in every plan.
    ignore_changes = [template[0].containers[0].image, client, client_version, scaling]
  }
}

# IAP calls the service as its service agent; nobody else may invoke it directly.
resource "google_cloud_run_v2_service_iam_member" "iap_invoker" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.map.name
  role     = "roles/run.invoker"
  member   = local.iap_agent
}

# People who may open the map through IAP.
resource "google_iap_web_cloud_run_service_iam_member" "viewer" {
  for_each = toset(var.viewer_members)

  project                = var.project_id
  location               = var.region
  cloud_run_service_name = google_cloud_run_v2_service.map.name
  role                   = "roles/iap.httpsResourceAccessor"
  member                 = each.key
}

# The deploy workflow: push images to this repository, roll out revisions of this service as the runtime account.
resource "google_artifact_registry_repository_iam_member" "deploy_push" {
  project    = var.project_id
  location   = var.region
  repository = google_artifact_registry_repository.web.name
  role       = "roles/artifactregistry.writer"
  member     = var.deploy_member
}

resource "google_cloud_run_v2_service_iam_member" "deploy_rollout" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.map.name
  role     = "roles/run.developer"
  member   = var.deploy_member
}

resource "google_service_account_iam_member" "deploy_acts_as_runtime" {
  service_account_id = var.service_account_name
  role               = "roles/iam.serviceAccountUser"
  member             = var.deploy_member
}
