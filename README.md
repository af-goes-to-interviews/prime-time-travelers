# Prime Time Travelers

Continuous file-streaming data pipeline with a BigQuery sink, built with Scala 3 and Apache Spark

![Data Engineering](https://img.shields.io/badge/Data_Engineering-Pipeline-0A66C2?style=flat)
![Portfolio](https://img.shields.io/badge/Portfolio-Project%203/3-green?style=flat)
[![Maintenance](https://img.shields.io/badge/Maintained-Yes-green.svg)](https://github.com/af-goes-to-interviews/prime-time-travelers)

![Scala](https://img.shields.io/badge/Scala-3-DC322F?style=flat&logo=scala&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-E25A1C?style=flat&logo=apachespark&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-4285F4?style=flat&logo=googlebigquery&logoColor=white)
![SQLite](https://img.shields.io/badge/SQLite-07405E?style=flat&logo=sqlite&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat&logo=docker&logoColor=white)
![Terraform](https://img.shields.io/badge/Terraform-7B42BC?style=flat&logo=terraform&logoColor=white)
![Linux](https://img.shields.io/badge/Linux-FCC624?style=flat&logo=linux&logoColor=black)

![GitHub last commit](https://img.shields.io/github/last-commit/af-goes-to-interviews/prime-time-travelers?style=flat)

## What's this?

### Story time

The Doctor asked for our help! There's a new and elusive alien species that likes to take cabs in New York and travel exactly a certain distance that is always a prime number; who knows what they're planning! The Doctor and Torchwood need to know the best time of day to lay in wait and observe them.  

### What it does

It looks for one-passenger cab rides with a trip distance that is a prime number, extracts their pick-up times, and counts them across five time-of-day categories: morning, lunch, afternoon, evening, and night. 

## How it works

### High-level architecture

#### Data generation
The [Replayer](replayer/README.md) project replays a historical dataset of taxi rides, publishing CSV files containing 100 records every 5 seconds.

#### Processing
The data is ingested from the `/opt/app/input` directory (as mounted in the `spark-job` Docker container), using Spark Structured Streaming. 

As detailed in [the pipeline docs](pipeline/README.md#what-can-it-do), the pipeline filters and aggregates the incoming records before loading the results in the BigQuery table `prime-time-travelers.buckets`.

```mermaid
---
title: Quick view of the data flow through the pipeline
config:
    theme: basic
---
flowchart TD
    A[big dataset] -->|load| B[Replayer]
    B -->|publish| C[input directory]
    C -->|load| D[Spark Streaming] 
    D -->|filter, aggregate|E[updated totals]
    E -->|overwrite|F[(BigQuery)]
    E -->|metadata|G[(ledger)]
```

#### Idempotency
The pipeline uses a metadata ledger and an overwrite strategy to ensure idempotent processing:
1) first step of processing a batch is filtering out records from files that have already been processed - the metadata ledger keeps track of those
2) current batch's aggregation is added to the previously stored totals; the updated totals are used to overwrite the contents of the BigQuery table
3) once the BigQuery write succeeds, the ledger is updated in a single transaction with details about processed files and current totals

This order makes retries safe:
- if the BigQuery write fails, the ledger remains unchanged, and the batch can be retried
- if the BigQuery write succeeds but the ledger transaction fails, the batch can be retried. The same totals are calculated, without double-counting. 

Restarting the Spark job does not cause files to be reprocessed, thanks to persistent checkpoints and the metadata ledger.

### Data contracts & governance
#### Upstream contracts
Input consists of CSV files containing 100 records each, split from a larger Kaggle dataset. A schema is enforced, based on the columns listed on the [dataset page](https://www.kaggle.com/datasets/elemento/nyc-yellow-taxi-trip-data/data).

Published files are retained indefinitely.

#### Downstream contracts 
The serving layer is the BigQuery `prime-time-travelers.buckets` table. It always contains exactly five rows, one for each time-of-day category (MORNING, LUNCH, AFTERNOON, EVENING, NIGHT). 

The table is overwritten with updated cumulative totals and retained indefinitely.

![BigQuery serving table](images/buckets.png)

### Reliability & operations
#### Failure points
1) loading into the sink can fail, causing the whole batch fail. Spark retries the batch using its saved checkpoint, and the metadata ledger ensures previously processed files aren't re-processed.
2) persisting the batch summary to the metadata ledger can fail after loading into the sink has been successful, causing the whole batch fail. The batch is retried, producing the same numbers, and updating the sink and the ledger again. During this interval, the sink is temporarily ahead of the ledger.
3) Spark checkpoints can be corrupted/removed. The metadata ledger is used as a source of truth, so processed files don't contribute multiple times.

#### Observability
The pipeline logs the ID of the current batch, processing results, and the outcome of major steps.

e.g. 
```text
15:30:11 INFO  PrimeTimeTravelers$ - Processing batch #1
15:30:12 INFO  PrimeTimeTravelers$ - Batch #1 results: 5 processed files, and updated buckets: HashMap(MORNING -> 40, AFTERNOON -> 22, LUNCH -> 27, EVENING -> 38, NIGHT -> 20)
15:30:21 INFO  PrimeTimeTravelers$ - Published to BigQuery.
15:30:21 INFO  PrimeTimeTravelers$ - Persisted metadata for batch #1.
15:30:21 INFO  PrimeTimeTravelers$ - Processing batch #2
15:30:21 INFO  PrimeTimeTravelers$ - Batch #2 results: 2 processed files, and updated buckets: HashMap(MORNING -> 40, AFTERNOON -> 26, LUNCH -> 32, EVENING -> 60, NIGHT -> 30)
15:30:27 INFO  PrimeTimeTravelers$ - Published to BigQuery.
15:30:27 INFO  PrimeTimeTravelers$ - Persisted metadata for batch #2.
15:30:27 INFO  PrimeTimeTravelers$ - Processing batch #3
15:30:27 INFO  PrimeTimeTravelers$ - Batch #3 results: 2 processed files, and updated buckets: HashMap(MORNING -> 42, AFTERNOON -> 32, LUNCH -> 32, EVENING -> 86, NIGHT -> 39)
15:30:34 INFO  PrimeTimeTravelers$ - Published to BigQuery.
15:30:34 INFO  PrimeTimeTravelers$ - Persisted metadata for batch #3.
```

### Constraints & design choices
#### Scalability
This project is designed to run on one machine; its scalability is therefore limited by the machine's capabilities.

Spark runs in local mode with `--driver-memory 2g`. This configuration is sufficient for the small 100-row CSV files used as input. Should the input files size increase, this configuration would need to be revisited.

#### Security
Google Cloud authentication is handled through Application Default Credentials.
Two identities are involved:
1) the Google account, used to authenticate locally and obtain permission to impersonate the service account
2) a dedicated service account, impersonated by the Google account and used by Spark to access BigQuery

A separate ADC credentials file is generated for Spark, configured to use service account impersonation.

The service account is granted only two roles, as written in the Terraform resource creation instructions:
1) `roles/bigquery.dataEditor`
2) `roles/bigquery.jobUser`

## Tech stack
* processing: Apache Spark Structured Streaming, Scala 3
* storage: SQLite, BigQuery
* infrastructure: Docker, Terraform
* scripting: Bash
* testing: MUnit

### Choices
* Why SQLite for the metadata ledger
  
It's lightweight and doesn't require a database server. Given that it holds only two tables (one of which always has only 5 rows), it's more than sufficient. Plus, it has support for transactions, and upserts.
* Why BigQuery
  
It provides a managed database for the serving layer, without maintaining infrastructure locally.
* Why structured streaming

There are a lot of taxi trips in New York, and The Doctor can be very impatient when it comes to results

Structured Streaming allows the pipeline to process incoming files incrementally,  without waiting for the entire dataset to be replayed.

## See it run

### Prerequisites

1. Required tools:

- SBT launcher (projects specify the version, which is downloaded automatically)
- Docker with the "docker compose" plugin
- Terraform
- Google Cloud CLI (`gcloud`)
- Python 3
- `curl`
- `sha256sum`

2. Required accounts and related configurations:
- create a Google account, and a billing account within GCloud - visit [https://console.cloud.google.com/welcome](https://console.cloud.google.com/welcome) if needed. Create a project with ID "prime-time-travelers" and associate the billing account with it
- create a Kaggle account, and generate an API token; choose "Or save it to ~/.kaggle/access_token, where the client will read it automatically:" when prompted

### Running the pipeline
A setup script is provided to create the necessary Google Cloud authentication configurations, download the necessary Spark-BigQuery connector library, initialize Terraform, and build the JARs. You might be prompted for permission to link to your Google account (accept when presented with the browser pop-up). Execute it by running the command (from the repository root directory):
```bash
./scripts/setup.sh
```
Apply the Terraform plan, to create the project resources:
```bash
cd infrastructure/terraform
terraform plan
terraform apply
```

Initialize the metadata ledger:
```bash
docker compose run --rm init
```
Start the pipeline:
```bash
docker compose run --rm spark-job
```

(Optional) Copy the metadata ledger locally, in case of extra curiosity:
```bash
docker run --rm \
  -v prime-time-travelers_metadata_ledger:/data:ro \
  -v "$(pwd)":/out \
  alpine cp /data/sqlite.db /out/sqlite.db
```

#### Data preparation and replay
Download the Kaggle dataset:
```bash
./scripts/download-data.sh
```
Start the [Replayer](replayer/README.md) from its directory (adjust paths if needed), in another terminal (it should run while the spark-job is up);
```bash
sbt -Dreplayer.inputDir=../raw -Dreplayer.outputDir=../data "run"
```


### Testing
Unit and integration tests can be executed from the `pipeline` directory using:
```bash
sbt clean test
```

Coverage report can be generated using:
```bash
sbt clean coverage test coverageReport
```

## What's next?

This is the second project in a series of 3 data engineering portfolio projects.

1) [Gringotts Clearinghouse](https://github.com/af-goes-to-interviews/gringotts-clearinghouse), a schedule-driven file-based batch data pipeline triggered by cron, implemented in Scala 3 with Cats Effect
2) [Eldritch Stalker](https://github.com/af-goes-to-interviews/eldritch-stalker), a micro-batch IoT data pipeline orchestrated with Apache Airflow, built with Scala 3 and Apache Spark
3) this one
