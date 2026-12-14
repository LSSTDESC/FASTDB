# FASTDB benchmarking

`fastdb-bench` publishes LASS alerts to an existing non-production FASTDB installation and saves the ingestion logs and run summary together. The plotting code will use this run directory when it is integrated.

## Install

If you already use `pipx`, install from the repository root with `pipx install --editable ./benchmarking`. The command is then available in shells configured for `pipx`.

For development in a virtual environment, run these commands from the repository root with Python 3.9 or newer:

```sh
python3 -m venv benchmarking/.venv
source benchmarking/.venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e ./benchmarking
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
  --timeout 1200 --output-dir benchmark-results
```

| Option | Meaning |
| --- | --- |
| `--alerts` | Required positive number of alerts to generate. |
| `--context` | Kubernetes context. Defaults to the context named `default`. |
| `--namespace` | Required namespace of the FASTDB installation. |
| `--timeout` | Positive timeout in seconds. Defaults to 1200. |
| `--output-dir` | Parent directory for run artifacts. Defaults to `benchmark-results` relative to the working directory. |

## Run artifacts

- `lass.log` contains LASS output for Avro schema 10 generation and publication.
- `brokerconsumer-counts.log` contains the LASS count-log entries added during the run, including per-batch parse, wrangle, and store timings.
- `brokerconsumer.log` contains container logs from the start of publishing.
- `source-importer/` contains timestamped pod logs for importer jobs observed during the run.
- `summary.json` records the target, images, schedule, producer duration as observed by the CLI, consumer count, importer job timestamps, and run status. Failed runs retain the artifacts captured before the error.

A run succeeds after observing the requested number of messages in completed MongoDB store batches and capturing logs from a successful importer job created after the consumer drained. The existing CronJob schedule is used, so the timeout should allow for at least one additional importer cycle. These are log-based checks. Verification of individual source IDs in PostgreSQL and plot generation are pending. The importer logs can include other collections configured for that installation.

See the [Helm LASS walkthrough](../helm/README.md#6-ingest-simulated-lass-alerts) for the existing manual ingestion process.
