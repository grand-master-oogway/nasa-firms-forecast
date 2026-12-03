variable "project_id" {
  type = string
}

variable "project_name" {
  type    = string
  default = "firms-ua"
}

variable "env" {
  type = string
}

variable "zone" {
  type = string
}

variable "machine_type" {
  type        = string
  description = "16 vCPU / 128 GB: a full fold (all horizons, full validation rows) fits in memory."
  default     = "n2-highmem-16"
}

variable "disk_size_gb" {
  type    = number
  default = 100
}

variable "subnetwork_self_link" {
  type = string
}

variable "service_account_email" {
  type        = string
  description = "Service account the VM runs as (the training account)."
}

variable "labels" {
  type    = map(string)
  default = {}
}

variable "startup_script" {
  type        = string
  description = "Bash script run at every boot."
}
