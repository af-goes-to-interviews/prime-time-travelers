# Pipeline

## What's this?

The data ingestion, transformation, and loading pipeline.

## What can it do?

Three operations: ingestion, transformation, and loading.

### Metadata Ledger
A small SQLite database that keeps track of the stream's processing state. It has two tables, `processed_files` and `buckets`.

### Ingest
Uses Spark Structured Streaming to continuously load CSV files from the `/opt/app/input` directory (as found in the `spark-job` Docker container) and applies a schema. 

### Transform
It checks that the files to which the records belong haven't already been processed, by querying the ledger. Records belonging to files that were already processed are filtered out. 

It filters records with a passenger count of 1, and a distance traveled that is a prime number (NB: if the number is fractional, then the decimal point is removed before checking if it's a prime. e.g. "12.3" miles traveled, "123" is checked).

The valid records are then grouped and counted, per the pick-up time (column `tpep_pickup_datetime`):
| Interval of time | Label |
| --| --|
|04:00 - 10:59 | MORNING|
|11:00 - 13:59| LUNCH|
|14:00 - 17:59| AFTERNOON|
|18:00 - 22:59| EVENING|
|23:00 - 03:59| NIGHT|

```mermaid
---
title: Quick overview of what happens during transformation
config:
    theme: basic
---
flowchart TD
    A[Have current batch] --> B[Filter out records from files that were already processed]
    B --> C[Filter out records for trips with more than 1 passenger]
    C --> D[Filter out records for trips with distance that is not a prime number]
    D --> E[Aggregate records by pick-up time and count them]
```

### Load
The current batch's aggregation is added to the existing bucket totals. The updated results are then written to BigQuery, in the `prime-time-travelers.buckets` table. 

Once the BigQuery write succeeds, the state (processed files and buckets) is persisted to the ledger.

## See it run

Follow the instructions from [the root README's "See it run" section](../README.md#see-it-run).

## Testing
Unit and integration tests for all pipeline steps can be executed using:
```bash
sbt clean test
```

Coverage report can be generated using:
```bash
sbt clean coverage test coverageReport
```