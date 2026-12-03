# Prime Time Travelers


-----
get the kaggle data set: 
- make a kaggle account
- generate an API token, choose "Or save it to ~/.kaggle/access_token, where the client will read it automatically:"
- careful, it's almost 2 Gb

python3 -m venv env
source env/bin/activate 
pip install kaggle
pip install six


kaggle datasets download -d elemento/nyc-yellow-taxi-trip-data --unzip
deactivate


-----

Project "Prime time travellers"

technologies:
docker
Spark structured streaming
gcp - bigQuery
terraform

- use the chicago taxi trips kaggle dataset (apparently you can download them)
- write a script to replay those events, to simulate streaming
- have a local spark, use structured streaming
- write the results to big query
- use teraform to manage the gcp resources

story:
Doctor Who asked for our help to track a strange tourist alien species, that likes to travel by taxi for a prime number of miles/km (whatever the dataset uses), and there would only be one passenger in the car. The Doctor wants to know the most common time of day (morning, lunch, afternoon, evening, night) when this happens.

! spark micro-batch execution is retryable => bigquery writes must tolerate retries

- spark in a docker container (apache/spark, with local spark-submit, again)
A fault-injection demo: kill the job mid-batch, restart it, and show zero duplicates and correct counts. That is the screenshot and README section that gets noticed.

Terraform: dataset, tables, service account with least privilege, GCS temp bucket

-----

use an litlle sqlite db to hold the names of files that have been processed
before processing a new batch, check the little table and exclude records from those files

record the files in the sqlite ledger + the new numbers & batch ID --> two tables

overwrite big query data with stuff from the ledger
 

processed_files
bucket_counts

why file ledger?
serves as source of truth
if something happens between the ledge commit and the big query commit, the big query data is stale, but gets refreshed on the next batch, because the batches are processed using the ledger as source of truth
protects against checkpoint wipe

-----
setup:

run setup.sh

cd infrastructure/terraform
terraform plan
terraform apply



----
docker compose run --rm init-metadata

to install:
terraform
google-cloud-cli

create local credentials: gcloud auth application-default login
set project: gcloud config set project prime-time-travelers

export TF_VAR_project_id="prime-time-travelers"

./spark-creds.sh

chmod 640 "$HOME/.config/ptt/spark-writer-adc.json"

echo "HOST_GID=$(id -g)" >> .env


---
see it run:
docker compose run --rm spark-job
sbt -Dreplayer.inputDir=/tmp/dataset -Dreplayer.outputDir=/home/af/Documents/Projects/Portfolio/prime-time-travelers/data "run"

-----
useful cmds

copy the metadata ledger locally:
docker run --rm \
  -v prime-time-travelers_metadata_ledger:/data:ro \
  -v "$(pwd)":/out \
  alpine cp /data/sqlite.db /out/sqlite.db


terraform validate
terraform plan
terraform state list

check billing is enabled: gcloud billing projects describe prime-time-travelers