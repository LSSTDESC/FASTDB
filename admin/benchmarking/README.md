# FASTDB benchmarking

`fastdb-bench` publishes LASS alerts to an existing non-production FASTDB installation and saves the ingestion logs, timing plots, and run summary together.

## Install

If you already use `pipx`, install from the repository root with `pipx install --editable ./admin/benchmarking`. The command is then available in shells configured for `pipx`. If you installed from the old directory, use `pipx install --force --editable ./admin/benchmarking` to update it.

For development in a virtual environment, run these commands from the repository root with Python 3.9 or newer:

```sh
python3 -m venv admin/benchmarking/.venv
source admin/benchmarking/.venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e ./admin/benchmarking
```

The install creates the `fastdb-bench` command in the virtual environment. Activate the environment in each new shell. The editable install picks up CLI code changes made in this checkout.

## Usage

Run on the single-node FASTDB VM with Docker, Git, `lass`, and `kubectl` available. Use the kubeconfig of the account running the benchmark. The namespace must have a running LASS-compatible broker consumer and source importer.

An administrator must opt in the namespace after verifying that its LASS broker, MongoDB, and PostgreSQL destinations are dedicated to testing. Keep other producers and consumers off the VM's LASS topic during the run, and start with no pending LASS traffic. A label enables benchmarking for that live namespace.

```sh
kubectl --context default label namespace fastdb-arbutus fastdb-benchmark=enabled
fastdb-bench --help
fastdb-bench --alerts 100 \
  --namespace fastdb-arbutus \
  --no-cleanup --timeout 1200 --output-dir benchmark-results
```

| Option | Meaning |
| --- | --- |
| `--alerts` | Required positive number of alerts to generate. |
| `--batch-size` | Optional number of alerts LASS generates before each publish. Must be positive and at most `--alerts`. By default, LASS generates all alerts before publishing. |
| `--cleanup` / `--no-cleanup` | Delete the run's scoped MongoDB and PostgreSQL records after a successful run. On by default. Use `--no-cleanup` to keep the data or to benchmark a target that has not opted in to cleanup. |
| `--context` | Kubernetes context. Defaults to the context named `default`. |
| `--namespace` | Required namespace of the FASTDB installation. |
| `--timeout` | Positive timeout in seconds. Defaults to 1200. |
| `--output-dir` | Parent directory for run artifacts. Defaults to `benchmark-results` relative to the working directory. |

To publish 100,000 alerts in batches of 10,000 on local Kind:

```sh
fastdb-bench --alerts 100000 --batch-size 10000 \
  --context kind-fastdb-local --namespace fastdb-local --no-cleanup --timeout 7200
```

## Run artifacts

- `lass.log` contains LASS output for Avro schema 10 generation and publication.
- `alert-manifest.jsonl` records one line per Kafka acknowledgement, with the run ID, source ID, object ID, topic, partition, and offset. It retains acknowledged deliveries if publishing stops partway through the run. It does not establish that those alerts were ingested.
- `brokerconsumer-counts.log` contains the LASS count-log entries added during the run, including per-batch parse, wrangle, and store timings.
- `brokerconsumer.log` contains container logs from the start of publishing.
- `source-importer/` contains timestamped pod logs for importer jobs observed during the run.
- `ingestion-timings.pdf` plots broker parse, wrangle, and store times against cumulative alert count, the distribution of store times, and the available timings from all captured importer logs. It works without a display.
- `summary.json` records the target, images, schedule, producer duration as observed by the CLI, consumer count, importer job timestamps, run status, and report status. Failed runs retain the artifacts captured before the error and can produce a partial report.

A run checks for the requested number of messages in completed MongoDB store batches and logs from a successful importer job created after the consumer drained. The timeout should allow for at least one additional importer cycle. These checks use the logs and Job status.

Overall importer durations cover all collections configured for each invocation. Per-batch durations use the LASS collection and are normalized to 50,000 sources when the importer runs with `-v` and logs batch counts. With the standard Helm log level, the report uses overall importer durations.

## Cleanup

Cleanup is on by default and supports Kind and direct Kubernetes installations. Use it on a FASTDB deployment dedicated to synthetic LASS alerts. In addition to the benchmark label, the namespace must explicitly opt in with `fastdb-benchmark-cleanup=enabled`. The deployment needs a LASS-only broker and importer, namespace-local databases, dedicated base processing versions, and no raw alert cache. Use `--no-cleanup` for other targets. For example, to opt in the local Kind namespace after verifying the installation:

```sh
kubectl --context kind-fastdb-local label namespace fastdb-local fastdb-benchmark-cleanup=enabled
fastdb-bench --alerts 10 --context kind-fastdb-local --namespace fastdb-local --cleanup
```

Cleanup starts after the ingestion checks and report finish. It uses the run's acknowledgement manifest and checks MongoDB provenance, the import watermark, PostgreSQL processing versions, and references from other data. The logs, plots, and manifest stay in the run directory, along with `cleanup.log`. Kafka data and shared root objects are kept. The two databases commit separately, so review `cleanup.log` if cleanup reports an error.

See the [Helm LASS walkthrough](../../helm/README.md#6-ingest-simulated-lass-alerts) for the existing manual ingestion process.
