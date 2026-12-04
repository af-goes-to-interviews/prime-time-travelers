# Replayer

## What's this?

A lightweight tool that replays a dataset in chunks.

## What can it do?

Loads all CSV files (one by one) in the directory specified by the `-Dreplayer.inputDir` system property, and splits each of them into chunks of 100 rows (except for the last chunk of each file, as expected). Each chunk is then reconstructed as a standalone CSV file, named `data_counter.csv`, and published to the directory indicated by the `-Dreplayer.outputDir` system property, at intervals of 5 seconds.

```mermaid
---
title: Quick overview of actions
config:
    theme: basic
---
flowchart TD
    A[Start Replayer] --> B[Load CSV file from the input directory]
    B --> C[Split file into chunks of 100 rows]
    C --> D[Publish chunks every 5 seconds]
    D --> |there still are some files left|B
    D --> |no more input files|E[Exhausted input, self-termination]
```

## Caution
Numbering of output files always starts with 1, so clean the directory at `-Dreplayer.outputDir` or files with matching names will be overwritten.

## See it run
### Configuration
There are two system properties to be set:
1) `-Dreplayer.inputDir`: where the huge dataset is
2) `-Dreplayer.outputDir`: where the small CSV files should be published

```bash
sbt -Dreplayer.inputDir=/tmp/dataset -Dreplayer.outputDir=/tmp/output "run"
```

