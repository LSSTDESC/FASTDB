# FASTDB benchmarking

`fastdb-bench` is a terminal command for benchmarking alert ingestion on an existing non-production FASTDB installation. One invocation will generate and publish LASS alerts, collect ingestion timings, and generate a report in the same run directory.

This scaffold provides argument validation and help. A valid invocation currently prints a placeholder message and exits with status `1` before contacting FASTDB, starting LASS, or writing results.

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

```sh
fastdb-bench --help
fastdb-bench --alerts 100 \
  --namespace fastdb-bench \
  --timeout 1200 --output-dir benchmark-results
```

| Option | Meaning |
| --- | --- |
| `--alerts` | Required positive number of alerts to generate. |
| `--context` | Kubernetes context. Defaults to the context named `default`. |
| `--namespace` | Required namespace of the FASTDB installation. |
| `--timeout` | Positive timeout in seconds. Defaults to 1200. |
| `--output-dir` | Parent directory for run artifacts. Defaults to `benchmark-results` relative to the working directory. |

## Planned run behavior

1. Verify that the live target and its ingestion destinations are approved for benchmarking before publishing alerts. Treat the checkout branch as an additional check.
2. Generate and publish alerts using LASS, collect consumer and importer timings, and verify that the expected run-specific sources reach PostgreSQL.
3. Save run metadata, raw logs, timing data, and the generated report together under the output directory.

See the [Helm LASS walkthrough](../helm/README.md#6-ingest-simulated-lass-alerts) for the existing manual ingestion process.
