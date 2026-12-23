# Benchmark FASTDB alert ingestion

`fastdb-bench` is a CLI that generates simulated alerts with [LASS](https://github.com/CanDIAPL/lass), imports them to FASTDB, and tracks and summarizes the import timing and disk usage. 

Use `fastdb-bench` on a **development FASTDB installation reserved for synthetic alerts**. Run it on your laptop for a local Kind installation, or on the VM that hosts a single-node development installation. Keep production and shared staging deployments out of these tests, even when you pass `--no-cleanup`.

LASS creates fake alerts and sends them to Kafka, a queue running in Docker on the same machine. FASTDB's broker consumer reads the queue and stores the alerts in MongoDB. A scheduled source importer copies the data it needs into PostgreSQL. The benchmark saves logs and timing plots for those steps.

## 1. Install the command

You need Docker running, Git, `kubectl`, and a Python environment that supports LASS. Keep `lass` in an environment with a Python executable beside it. From the FASTDB repository root, install both tools into the same environment (e.g. `venv` or `conda`):

```sh
python -m pip install lass -e ./admin/benchmarking
fastdb-bench --help
```


## 2. Run a small test

This example sends 10 alerts and keeps the data so you can inspect it. Before running it, replace `YOUR_CONTEXT` and `YOUR_NAMESPACE` and follow the setup checks below.

```sh
fastdb-bench --alerts 10 --context YOUR_CONTEXT --namespace YOUR_NAMESPACE --no-cleanup
```

### Choose and check the FASTDB installation

A **context** tells `kubectl` which cluster and account to use. A **namespace** identifies the group of FASTDB services inside that cluster. Use the same context and namespace when checking the deployment, applying labels, and running the benchmark.

| Where FASTDB runs | Where to run the command | Context and namespace |
| --- | --- | --- |
| [Local Kind](../../helm/LOCAL_KIND.md) | On your laptop, where Docker runs | Usually `kind-fastdb-local` and `fastdb-local` |
| [Single-node development VM](../../helm/README.md) | On the development VM | Run `kubectl config current-context` for the context. Use the namespace set by `global.namespace` in that VM's Helm values file (`default` and `fastdb-arbutus` by default). |

### label the install for benchmarking

In order to run the benchmarking, the kubernetes namespace requires labels to be set. This is intended to prevent benchmarking from being run on production or shared deployments. 

**Set benchmark labels only on development installs reserved for synthetic alerts.** Keep both labels off production and shared staging namespaces. The labels record operator approval, so verify the target before adding either one.

- `fastdb-benchmark=enabled` allows the CLI to publish synthetic alerts to this namespace. The benchmark requires it even with `--no-cleanup`.
- `fastdb-benchmark-cleanup=enabled` allows the CLI to attempt deletion of the run's records after a successful benchmark. The benchmark label and the additional cleanup checks still apply. See [Cleanup](#cleanup).

To set the label on the development namespace:

```sh
kubectl --context "$context" label namespace "$namespace" fastdb-benchmark=enabled
```

## 3. Run a larger benchmark

See [Cleanup](#cleanup) before using the default deletion behavior. For a larger run, `--batch-size` bounds how many alerts LASS generates in memory before sending them. It does not limit the total data written to Kafka or the databases. As an example, run 100,000 alerts in batches of 10,000:

```sh
fastdb-bench --alerts 100000 --batch-size 10000 \
  --context "$context" --namespace "$namespace" --no-cleanup --timeout 7200
```

| Option | What it controls |
| --- | --- |
| `--alerts` | Required number of alerts. Must be positive. |
| `--batch-size` | Optional number of alerts LASS generates before each send. Must be between 1 and `--alerts`. If omitted, LASS generates the whole run before sending. |
| `--controlled-imports` | Pause scheduled imports and run one importer job per publish batch. Requires `--batch-size`. |
| `--trim-kafka` | Delete consumed records from the dedicated LASS Kafka topic after each verified importer batch. Requires `--controlled-imports`. Off by default. |
| `-v`, `--verbose` | Show each source importer job’s progress in the terminal, including its elapsed Kubernetes job time when available. |
| `--context` | Cluster and account. Defaults to the context literally named `default`. |
| `--namespace` | Required FASTDB namespace. |
| `--timeout` | Time allowed for setup, publishing, and observing ingestion, in seconds. Defaults to 1,200 (20 minutes). Allow time for an importer job to start after MongoDB receives the last batch. |
| `--output-dir` | Where to save results. Defaults to `benchmark-results` under your current directory. |
| `--run-name` | Name for the results directory and report title, for example `kind-100k`. Use 1–40 lowercase letters, digits, or hyphens, starting and ending with a letter or digit. The directory must be new. If omitted, the CLI generates a name. |
| `--cleanup` / `--no-cleanup` | Cleanup is on by default. Use `--no-cleanup` to keep the data or when the namespace has not opted in to deletion. |

### FASTDB configuration

FASTDB needs to configured to read from the LASS broker to run the benchmarking

Confirm the namespace has a ready `brokerconsumer` deployment and an active `source-importer` schedule. Replace the example values below for your VM.

```sh
context=kind-fastdb-local
namespace=fastdb-local
kubectl --context "$context" -n "$namespace" get deployment brokerconsumer
kubectl --context "$context" -n "$namespace" get cronjob source-importer
```

The consumer must read the LASS topic `lass-topic` from the machine's Kafka port `19092` and decode schema v10.0 with its configured Avro schema file. The chart loads the broker configuration from the file named by `ingestion.brokerConsumer.config`. Set `ingestion.sourceImporter.collections` to include the same MongoDB collection prefix used by that broker. The MongoDB and PostgreSQL services must be in the FASTDB namespace.

**Check this configuration before rebuilding.** Some local and VM development values files still use inline broker settings that the current ingestion template does not read. The [Arbutus broker configuration](../../helm/fastdb/brokerconfigs/brokerconsumer_candiapl_staging.yaml) shows the format. For a development benchmark, use a separate file with only its `lass` entry under `brokers`. Set the importer collections to that entry's `mongodb_collection_base`. The broker pod needs a working route back to Docker on the host. The single-node installer can supply the node address, and Kind uses the Docker host gateway configured in its local values.

When rebuilding Kind, make sure the image tag built by Docker Compose matches the tag the local installer loads and the chart deploys. Their defaults can differ. Run the benchmark with an account that can read the FASTDB workloads and their logs and use `kubectl exec` in the namespace.

Have the person responsible for the installation confirm that it uses test databases and that no other producer or FASTDB deployment uses its LASS topic. Start with the queue drained.

### Using equal-sized importer batches

Run 100,000 alerts as ten 10,000-source importer jobs:

```sh
fastdb-bench --alerts 100000 --batch-size 10000 --controlled-imports \
  --context "$context" --namespace "$namespace" --timeout 43200
```

Use `--trim-kafka` only when every consumer can discard replay history for
`lass-topic`. It works with the standard single-node brokerconsumer and a
single-partition topic on the local `lassbroker` container. The active FASTDB
consumer group must be caught up before the run. After each batch, the tool
verifies the alert IDs in PostgreSQL, checks the batch's Kafka offsets, and waits
for FASTDB to commit through the batch. It then deletes the topic prefix up to
that boundary, including any older records. This affects all consumer groups.
The summary records the confirmed boundary for each trimmed batch. Kafka frees
space when it removes log segments, so disk usage can lag behind the trim.
This option is separate from database cleanup.

Start with a drained Kafka queue and no pending imports in MongoDB. The CLI pauses the regular schedule, waits for any active scheduled job, and starts one job after each batch reaches MongoDB. It verifies the job's source count and checks the exact source IDs in PostgreSQL before sending the next batch. This mode requires a verbose LASS-only importer with no separate import-window splitting, and permission to patch the schedule, create and delete jobs, and run commands in the FASTDB shell pod. Use it only on your development installation. If that namespace has not opted in to cleanup, add `--no-cleanup`.

The CLI restores the original schedule when it exits and cancels its active job if the run stops early. After a forced process kill or lost cluster connection, check whether the schedule is still paused before running again.

## 4. Read the results

Open the run directory printed by the command:

- `ingestion-timings.pdf` shows broker timings, actual import times for nonempty LASS batches, and estimated capacity for a 10-hour observing night. It also shows the estimated hours needed to process 7 million alerts against that 10-hour window. Both estimates divide the timed broker alert count by measured broker and importer work. They add the stages as if they ran in sequence, exclude time waiting for the scheduled importer, and use overall importer timings across all configured collections. Detailed batch timings require the importer to run with `-v` and emit batch counts. The importer image must include the timing code.
- `query-benchmark.json` records processing-version-aware counts for `root_diaobject`, `diasource`, and `diaforcedsource`, plus the duration and returned row count for two queries. The cone search selects root objects within 1 arcminute of a point taken from the database. The topic query fetches detections for the configured LASS broker and `lass-topic` in that processing version, including earlier runs still visible in it. The report shows these results in a separate column.
- `disk-usage.json` identifies the PostgreSQL and MongoDB volume claims, storage classes, and data mounts. The report shows free space before publishing, free space after ingestion, and the difference. Successful cleanup adds a third reading. With `--no-cleanup`, the report says **No cleanup**. This measures filesystem free space, including other writes on the same filesystem. If both databases share a disk, their readings may repeat and should not be added together.
- `summary.json` gives the run status, counts, timing totals, and any error.
- `alert-manifest.jsonl` lists the source and object IDs and Kafka location for each accepted message. Kafka acceptance confirms publishing. The normal run checks MongoDB store logs and a later successful importer job. It does not look up each source in PostgreSQL.
- `created-roots.jsonl` lists roots that appeared during a controlled run and were linked to its objects afterward. The CLI reads the starting root IDs after pausing the importer and checks the run's object-to-root links before restoring the schedule.
- `lass.log`, `brokerconsumer.log`, `brokerconsumer-counts.log`, and `source-importer/` contain the logs used to diagnose a run. A failed run can still have logs and a partial report.

## Cleanup

Cleanup is on by default. It checks that the importer and broker are set up only for LASS, raw alert caching is off, and the importer uses dedicated base processing versions. If the namespace has not opted in to cleanup, the default command stops before sending alerts. Use `--no-cleanup` to benchmark an approved development namespace while keeping its data. To opt a verified development installation in to deletion:

```sh
kubectl --context "$context" label namespace "$namespace" fastdb-benchmark-cleanup=enabled
fastdb-bench --alerts 10 --context "$context" --namespace "$namespace"
```

After a successful ingestion run with a saved report, the tool checks the exact source and object IDs in the manifest against stored records. It then removes the matching records from PostgreSQL and MongoDB and writes progress to `cleanup.log`. Run controlled imports on a development installation where the benchmark is the only writer creating roots. Standard scheduled runs preserve all root objects. The logs, plots, manifests, and Kafka messages are preserved. Database space can be reused after deletion. The Docker disk image may stay the same size.
