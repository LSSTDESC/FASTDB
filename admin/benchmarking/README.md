# Benchmark FASTDB alert ingestion

Use `fastdb-bench` on a **development FASTDB installation reserved for synthetic alerts**. Run it on your laptop for a local Kind installation, or on the VM that hosts a single-node development installation. Keep production and shared staging deployments out of these tests, even when you pass `--no-cleanup`.

LASS creates fake alerts and sends them to Kafka, a queue running in Docker on the same machine. FASTDB's broker consumer reads the queue and stores the alerts in MongoDB. A scheduled source importer copies the data it needs into PostgreSQL. The benchmark saves logs and timing plots for those steps.

## 1. Install the command

You need Docker running, Git, `kubectl`, and a Python environment that supports LASS. Keep `lass` in an environment with a Python executable beside it. From the FASTDB repository root, install both tools into the same environment. For example, if you already have a supported Conda environment named `fastdb`:

```sh
conda activate fastdb
python -m pip install lass -e ./admin/benchmarking
fastdb-bench --help
```

With an activated virtual environment, use the same pip command. If you installed the benchmark with `pipx` from its old location, refresh it with `pipx install --force --editable ./admin/benchmarking` and activate the environment containing `lass` before running it.

## 2. Choose and check the FASTDB installation

A **context** tells `kubectl` which cluster and account to use. A **namespace** identifies the group of FASTDB services inside that cluster. Use the same context and namespace when checking the deployment, applying labels, and running the benchmark.

| Where FASTDB runs | Where to run the command | Context and namespace |
| --- | --- | --- |
| [Local Kind](../../helm/LOCAL_KIND.md) | On your laptop, where Docker runs | Usually `kind-fastdb-local` and `fastdb-local` |
| [Single-node development VM](../../helm/README.md) | On the development VM | Run `kubectl config current-context` for the context. Use the namespace set by `global.namespace` in that VM's Helm values file. |

On either installation, confirm the namespace has a ready `brokerconsumer` deployment and an active `source-importer` schedule. Replace the example values below for your VM.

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

**Set benchmark labels only on development installs reserved for synthetic alerts.** Keep both labels off production and shared staging namespaces. The labels record operator approval, so verify the target before adding either one.

- `fastdb-benchmark=enabled` allows the CLI to publish synthetic alerts to this namespace. The benchmark requires it even with `--no-cleanup`.
- `fastdb-benchmark-cleanup=enabled` allows the CLI to attempt deletion of the run's records after a successful benchmark. The benchmark label and the additional cleanup checks still apply. See [Cleanup](#cleanup).

To allow publishing on the development namespace you checked:

```sh
kubectl --context "$context" label namespace "$namespace" fastdb-benchmark=enabled
```

## 3. Run a small test

Start with 10 alerts. This command keeps the data so you can inspect it. See [Cleanup](#cleanup) before using the default deletion behavior.

```sh
fastdb-bench --alerts 10 --context "$context" --namespace "$namespace" --no-cleanup
```

For a larger run, `--batch-size` bounds how many alerts LASS generates in memory before sending them. It does not limit the total data written to Kafka or the databases. As an example, run 100,000 alerts in batches of 10,000:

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

### Compare equal-sized importer batches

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

- `query-benchmark.json` records processing-version-aware counts for `root_diaobject`, `diasource`, and `diaforcedsource`, plus the duration and returned row count for two queries. The cone search selects root objects within 1 arcminute of a point taken from the database. The topic query fetches detections for the configured LASS broker and `lass-topic` in that processing version, including earlier runs still visible in it. The report shows these results in a separate column.
- `disk-usage.json` identifies the PostgreSQL and MongoDB volume claims, storage classes, and data mounts. The report shows free space before publishing, free space after ingestion, and the difference. Successful cleanup adds a third reading. With `--no-cleanup`, the report says **No cleanup**. This measures filesystem free space, including other writes on the same filesystem. If both databases share a disk, their readings may repeat and should not be added together.

- `summary.json` gives the run status, counts, timing totals, and any error.
- `ingestion-timings.pdf` shows broker timings, actual import times for nonempty LASS batches, and estimated capacity for a 10-hour observing night. It also shows the estimated hours needed to process 7 million alerts against that 10-hour window. Both estimates divide the timed broker alert count by measured broker and importer work. They add the stages as if they ran in sequence, exclude time waiting for the scheduled importer, and use overall importer timings across all configured collections. Detailed batch timings require the importer to run with `-v` and emit batch counts. The importer image must include the timing code.
- `alert-manifest.jsonl` lists the source and object IDs and Kafka location for each accepted message. Kafka acceptance confirms publishing. The normal run checks MongoDB store logs and a later successful importer job. It does not look up each source in PostgreSQL.
- `created-roots.jsonl` lists roots that appeared during a controlled run and were linked to its objects afterward. The CLI reads the starting root IDs after pausing the importer and checks the run's object-to-root links before restoring the schedule.
- `lass.log`, `brokerconsumer.log`, `brokerconsumer-counts.log`, and `source-importer/` contain the logs used to diagnose a run. A failed run can still have logs and a partial report.

The dashed importer lines estimate time spent in logged write stages (inserts, updates, cutout storage, and commits) and the remaining time. The remaining time includes computation, reads, and work the log does not separate, such as copying reads into temporary tables.

The query test runs before cleanup using the authenticated FASTDB Python client. It uses the importer's source processing version for the count, cone search, and topic endpoints. Counts are the records visible through that processing version. Timings cover the web API request and response decoding, excluding login, the count requests, and cone-center selection. On `kind-fastdb-local` in the `fastdb-local` namespace, the benchmark automatically uses the `local-kind-cronjob` profile from `~/.fastdb.ini`. Keep that file private (`chmod 600 ~/.fastdb.ini`). To override the saved login or use another development installation, set both `FASTDB_BENCH_USERNAME` and `FASTDB_BENCH_PASSWORD`. Before publishing alerts, the benchmark checks the API login from the same shell pod used for the timed queries. If the credentials are missing or the check fails, answer `y` to continue with ingestion only. Enter, `n`, or closed input stops the benchmark before it publishes alerts. If you continue, the report marks the API queries as skipped.

## Cleanup

Cleanup is on by default. It checks that the importer and broker are set up only for LASS, raw alert caching is off, and the importer uses dedicated base processing versions. If the namespace has not opted in to cleanup, the default command stops before sending alerts. Use `--no-cleanup` to benchmark an approved development namespace while keeping its data. To opt a verified development installation in to deletion:

```sh
kubectl --context "$context" label namespace "$namespace" fastdb-benchmark-cleanup=enabled
fastdb-bench --alerts 10 --context "$context" --namespace "$namespace"
```

After a successful ingestion run with a saved report, the tool checks the exact source and object IDs in the manifest against stored records. It also checks the importer checkpoint, which records how far it has read, and looks for references from outside the run. It then removes the matching records from PostgreSQL and MongoDB and writes progress to `cleanup.log`. In controlled mode, it also removes roots that were absent from the starting snapshot, are linked to the run's objects, and have no references after those objects are removed. Run controlled imports on a development installation where the benchmark is the only writer creating roots. Standard scheduled runs preserve all root objects. The logs, plots, manifests, and Kafka messages are preserved. Database space can be reused after deletion. The Docker disk image may stay the same size.

A partial report is enough for cleanup when ingestion completed and the manifest is complete. PostgreSQL and MongoDB commit separately. If cleanup fails, inspect `summary.json` and `cleanup.log` before taking further action. Starting another benchmark publishes a new set of alerts.
