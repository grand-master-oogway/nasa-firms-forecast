variable "project_id" {
  type = string
}

variable "project_number" {
  type        = string
  description = "Numeric project id (names the IAP service agent)."
}

variable "env" {
  type = string
}

variable "project_name" {
  type    = string
  default = "firms-ua"
}

variable "region" {
  type = string
}

variable "serving_bucket" {
  type        = string
  description = "Bucket holding latest/forecast.json."
}

variable "service_account_email" {
  type        = string
  description = "Runtime identity of the service (reads latest/ of the serving bucket)."
}

variable "service_account_name" {
  type        = string
  description = "Resource name of the runtime account (the deploy account acts as it when it rolls out a revision)."
}

variable "deploy_member" {
  type        = string
  description = "CI identity that pushes images and rolls out revisions."
}

variable "viewer_members" {
  type        = list(string)
  description = "People allowed through IAP, e.g. [\"user:you@example.com\"]. Usually granted by hand (see README)."
  default     = []
}

variable "labels" {
  type    = map(string)
  default = {}
}
