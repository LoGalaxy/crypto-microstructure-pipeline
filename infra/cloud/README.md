# Running the pipeline on a cloud VM

The VM runs exactly the same stack as the laptop: Kafka, TimescaleDB and Grafana in Docker,
Spark from the project venv (`local[N]`), the producer and the jobs from the repository.
Nothing is exposed to the internet: the published ports are bound to `127.0.0.1` in
`infra/docker-compose.yml`, and Grafana is reached through an SSH tunnel.

## 1. Machine

| | Minimum | Recommended |
|---|---|---|
| vCPU | 8 | 16 (Spark `local[8]` plus Kafka, TimescaleDB and the producer without contention) |
| RAM | 16 GB | 32 GB |
| Disk | 50 GB SSD | 50 GB SSD (dataset 1.6 GB, images about 3 GB, Kafka topic up to a few GB) |
| OS | Ubuntu 22.04 or 24.04 LTS, x86_64 or arm64 | |

Cloud vCPUs are usually hyperthreads: 16 vCPU = 8 physical cores. E2 must not use more Spark
cores than physical cores, so record `nproc` and `lscpu` (model, threads per core) with the
results.

Inbound firewall: SSH (22) only, ideally restricted to your own IP address. Do not open 3000,
5432 or 9092.

### Example: Google Compute Engine

    gcloud compute instances create crypto-pipeline \
      --zone=asia-east2-a --machine-type=n2-standard-16 \
      --image-family=ubuntu-2204-lts --image-project=ubuntu-os-cloud \
      --boot-disk-size=50GB --boot-disk-type=pd-ssd

`n2-standard-16` is 16 vCPU (8 physical cores) and 64 GB, on a fixed CPU platform, so runs are
comparable from one day to the next (shared-core `e2` types are noisier). GCE allows only SSH by default (`default-allow-ssh`); no other rule is needed. Any provider
works the same way (AWS `m6i.4xlarge`, Azure `D16s_v5`, a university VM, ...).

### Budget alert (before creating anything paid)

Set an alert at a few tens of dollars so that a forgotten VM is noticed:

- GCE: Billing -> Budgets & alerts -> Create budget (alerts at 50 %, 90 %, 100 %), or

      gcloud billing budgets create --billing-account=<ACCOUNT_ID> \
        --display-name=crypto-pipeline --budget-amount=50USD \
        --threshold-rule=percent=0.5 --threshold-rule=percent=0.9 --threshold-rule=percent=1.0

- AWS: Billing -> Budgets -> Create budget; Azure: Cost Management -> Budgets.

Free VMs (university, own server) need no budget, but note who else uses the machine: other
loads distort the benchmarks.

## 2. Setup (about 10 minutes)

From the laptop, copy the script and run it with agent forwarding (the repository is private;
your GitHub SSH key stays on the laptop):

    scp infra/cloud/bootstrap.sh <user>@<vm>:
    ssh -A <user>@<vm> 'bash bootstrap.sh'

It installs Docker and the Compose plugin, Java 17, uv and Python 3.11, clones the repository
into `~/crypto-microstructure-pipeline`, creates `.venv`, starts the stack, creates the topics,
applies `infra/sql/`, checks the services and runs the tests. Run it again at any time: every
step is idempotent. Log out and back in afterwards so that `docker` works without `sudo`.

## 3. Data

Copy the validated Parquet files from the laptop (1.6 GB, identical bytes, so results are
comparable):

    rsync -az --progress data/parquet/ <user>@<vm>:crypto-microstructure-pipeline/data/parquet/
    rsync -az data/manifest_aggTrades.csv <user>@<vm>:crypto-microstructure-pipeline/data/

Or rebuild them on the VM from Binance (`FETCH_DATA=1 bash bootstrap.sh`, a few GB of ZIP
downloads, raw files deleted after each validated day).

## 4. Running

    ssh -A -L 3000:localhost:3000 <user>@<vm>    # the tunnel gives Grafana at http://localhost:3000
    cd ~/crypto-microstructure-pipeline && source .venv/bin/activate
    export SPARK_LOCAL_IP=127.0.0.1

Every command of the main README works unchanged (Kafka at `localhost:9092`, TimescaleDB at
`localhost:5432`). Run long experiments inside `tmux` so that a dropped SSH connection does
not stop them. Bring the results back with:

    rsync -az <user>@<vm>:crypto-microstructure-pipeline/results/ results/

and commit them from the laptop (`git push` from the VM also works with `ssh -A`).

## 5. Stop and delete

Stopping the VM stops CPU billing (the disk is still billed); deleting it stops everything.

    sudo shutdown -h now                                              # from the VM
    gcloud compute instances stop   crypto-pipeline --zone=asia-east2-a
    gcloud compute instances delete crypto-pipeline --zone=asia-east2-a   # also deletes the disk

Check afterwards that nothing is left: `gcloud compute instances list` and
`gcloud compute disks list` must be empty (or the equivalent pages of your provider).
