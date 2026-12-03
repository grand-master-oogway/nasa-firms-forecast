# The training VM: a large Spot machine that is stopped except while experiments run. No external IP; SSH through IAP;
# runs as the training account (reads gold). Logs to the MLflow server on the Dagster VM (internal network).
resource "google_compute_instance" "train" {
  name         = "${var.project_name}-${var.env}-train"
  project      = var.project_id
  zone         = var.zone
  machine_type = var.machine_type
  labels       = var.labels
  tags         = ["iap-access", "firms-training"]

  # Created stopped. Terraform then ignores the state, so an apply never stops a running experiment.
  desired_status            = "TERMINATED"
  allow_stopping_for_update = true

  scheduling {
    provisioning_model          = "SPOT"
    preemptible                 = true
    automatic_restart           = false
    on_host_maintenance         = "TERMINATE"
    instance_termination_action = "STOP" # a preempted VM keeps its disk; restart it and resume
  }

  boot_disk {
    initialize_params {
      image = "debian-cloud/debian-12"
      size  = var.disk_size_gb
      type  = "pd-balanced"
    }
  }

  network_interface {
    subnetwork = var.subnetwork_self_link
  }

  service_account {
    email  = var.service_account_email
    scopes = ["cloud-platform"] # actual access is limited by the service account's IAM roles
  }

  shielded_instance_config {
    enable_secure_boot          = true
    enable_vtpm                 = true
    enable_integrity_monitoring = true
  }

  metadata = {
    enable-oslogin = "TRUE"
    startup-script = var.startup_script
  }

  lifecycle {
    ignore_changes = [desired_status]
  }
}
