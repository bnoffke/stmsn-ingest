provider "google" {
  project = var.project
  region  = var.region
}

# Buckets are owned by stmsn-infra; referenced here, never created.
data "google_storage_bucket" "bronze" {
  name = var.bronze_bucket
}

data "google_storage_bucket" "meta" {
  name = var.meta_bucket
}

resource "google_service_account" "ingest_runner" {
  account_id   = "ingest-runner"
  display_name = "stmsn-ingest — pipeline runner"
  description  = "Runs the stmsn-ingest pipelines: writes bronze partitions, syncs the DuckLake catalog"
}

# Additive members (not authoritative bindings): stmsn-infra manages its own
# authoritative iam_bindings on these buckets for other roles.
resource "google_storage_bucket_iam_member" "runner_bronze" {
  bucket = data.google_storage_bucket.bronze.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.ingest_runner.email}"
}

resource "google_storage_bucket_iam_member" "runner_meta" {
  bucket = data.google_storage_bucket.meta.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.ingest_runner.email}"
}

resource "google_service_account_iam_member" "impersonators" {
  for_each           = toset(var.impersonators)
  service_account_id = google_service_account.ingest_runner.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = each.value
}

# Container only: the value is added with gcloud, because a value set here would
# be readable in the Terraform state. See docs/census.md.
resource "google_secret_manager_secret" "census_api_key" {
  secret_id = "census-api-key"

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_iam_member" "runner_census_api_key" {
  secret_id = google_secret_manager_secret.census_api_key.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.ingest_runner.email}"
}

output "service_account_email" {
  value = google_service_account.ingest_runner.email
}
