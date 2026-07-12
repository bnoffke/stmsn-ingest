variable "project" {
  description = "GCP project ID"
  type        = string
  default     = "madison-municipal-data"
}

variable "region" {
  description = "Default region"
  type        = string
  default     = "us-central1"
}

variable "bronze_bucket" {
  description = "Pre-existing bronze data bucket (owned by stmsn-infra)"
  type        = string
  default     = "stmsn-bronze"
}

variable "meta_bucket" {
  description = "Pre-existing metadata bucket holding the DuckLake catalog (owned by stmsn-infra)"
  type        = string
  default     = "stmsn-meta"
}

variable "impersonators" {
  description = "Principals allowed to impersonate the ingest-runner SA (for local pipeline runs)"
  type        = list(string)
  default     = ["user:bnoffke3790@gmail.com"]
}
