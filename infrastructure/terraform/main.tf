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

resource "google_bigquery_dataset" "ptt" {
  dataset_id  = "prime_time_travelers"
  location    = "EU"
  description = "Prime Time Travelers analytical dataset"
}

resource "google_bigquery_table" "buckets" {
  dataset_id = google_bigquery_dataset.ptt.dataset_id
  table_id   = "buckets"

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
    }
  ])
}