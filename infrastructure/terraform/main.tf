terraform {
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = "europe-west1"
}

data "google_client_openid_userinfo" "current" {}

resource "google_bigquery_dataset" "ptt" {
  dataset_id                      = "prime_time_travelers"
  location                        = "EU"
  description                     = "Prime Time Travelers analytical dataset"
  default_table_expiration_ms     = 5184000000
  default_partition_expiration_ms = 5184000000
}

resource "google_bigquery_table" "buckets" {
  dataset_id          = google_bigquery_dataset.ptt.dataset_id
  table_id            = "buckets" 

  schema = jsonencode([
    {
      name = "label"
      type = "STRING"
      mode = "REQUIRED"
    },
    {
      name = "count"
      type = "INT64"
      mode = "REQUIRED"
    },
    {
      name = "pct"
      type = "FLOAT64"
      mode = "REQUIRED"
    }
  ])
}

resource "google_project_service" "iam" {
  service = "iam.googleapis.com"

  disable_on_destroy = false
}

resource "google_service_account" "spark" {
  account_id   = "ptt-spark-writer"
  display_name = "Prime Time Travelers Spark Writer"

  depends_on = [google_project_service.iam]
}

resource "google_bigquery_dataset_iam_member" "spark_editor" {
  dataset_id = google_bigquery_dataset.ptt.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.spark.email}"
}

resource "google_project_iam_member" "spark_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.spark.email}"
}

resource "google_project_service" "iamcredentials" {
  service            = "iamcredentials.googleapis.com"
  disable_on_destroy = false
}

resource "google_service_account_iam_member" "spark_impersonation" {
  service_account_id = google_service_account.spark.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "user:${data.google_client_openid_userinfo.current.email}"
}