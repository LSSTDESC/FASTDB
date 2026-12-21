"""Parse fastdb-bench options and write the outcome of a single run."""

import argparse
from pathlib import Path
import re
import subprocess
import sys
import tempfile

import yaml

from fastdb_bench_run import Benchmark, BenchmarkError


def positive_int(value):
    """Parse a strictly positive integer for an argparse option."""
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("expected a positive integer") from None
    if number <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def error_message(error):
    """Include subprocess stderr, which Python's exception message omits."""
    detail = str(error) or type(error).__name__
    if isinstance(error, subprocess.CalledProcessError) and error.stderr:
        return f"{detail}\n{error.stderr.strip()}"
    return detail


def run_and_report(benchmark):
    """Collect ingestion logs, then plot whatever was captured."""
    exit_code = 0
    try:
        benchmark.run()
    except KeyboardInterrupt:
        benchmark.summary.update(status="interrupted", error="Interrupted by user.")
        return 130
    except (BenchmarkError, OSError, subprocess.SubprocessError, ValueError,
            KeyError, StopIteration, yaml.YAMLError) as error:
        detail = error_message(error)
        benchmark.summary["error"] = detail
        print(f"fastdb-bench: {detail}", file=sys.stderr)
        exit_code = 1

    return report_run(benchmark, exit_code)


def report_run(benchmark, exit_code=0):
    """Plot any captured logs and measurements, including partial results."""
    if not (benchmark.directory / "source-importer").exists():
        return exit_code
    try:
        from performancestats import plot_run

        report = plot_run(benchmark.directory, benchmark.summary.get("lass_collection"),
                          alert_count=benchmark.args.alerts)
        benchmark.summary.update(report)
        if report["report_status"] == "unavailable":
            print(f"fastdb-bench: {report['report_reason']}", file=sys.stderr)
            return 1
    except KeyboardInterrupt:
        benchmark.summary["report_status"] = "interrupted"
        return 130
    except (ImportError, OSError, RuntimeError, ValueError) as error:
        detail = error_message(error)
        benchmark.summary.update(report_status="failed", report_error=detail)
        print(f"fastdb-bench: could not generate timing plots: {detail}", file=sys.stderr)
        return 1
    return exit_code


def main(argv=None):
    """Run the benchmark and return the process exit status."""
    parser = argparse.ArgumentParser(
        prog="fastdb-bench",
        description="Run a FASTDB ingestion benchmark and save logs, timing plots, and a summary.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--alerts", required=True, type=positive_int, help="number of alerts to generate")
    parser.add_argument("--batch-size", type=positive_int, help="number of alerts LASS generates before each publish")
    parser.add_argument("--controlled-imports", action="store_true",
                        help="run and verify one importer job per publish batch before sending the next batch")
    parser.add_argument("--trim-kafka", action="store_true",
                        help="delete consumed LASS topic records after each verified controlled import")
    parser.add_argument("--cleanup", action=argparse.BooleanOptionalAction, default=True,
                        help="delete this run's ingested alerts from an approved Kubernetes installation")
    parser.add_argument("--context", default="default", help="Kubernetes context for the FASTDB installation")
    parser.add_argument("--namespace", required=True, help="namespace of the FASTDB installation")
    parser.add_argument("--timeout", type=positive_int, default=1200, help="benchmark timeout in seconds")
    parser.add_argument("--output-dir", type=Path, default=Path("benchmark-results"), help="parent directory for run results")
    parser.add_argument("--run-name", help="name for the run directory and report title (default: generated)")
    parser.add_argument("-v", "--verbose", action="store_true",
                        help="show source importer job progress")
    args = parser.parse_args(argv)
    if args.batch_size is not None and args.batch_size > args.alerts:
        parser.error("--batch-size must be at most --alerts")
    if args.controlled_imports and args.batch_size is None:
        parser.error("--controlled-imports requires --batch-size")
    if args.trim_kafka and not args.controlled_imports:
        parser.error("--trim-kafka requires --controlled-imports")
    if args.run_name is not None and not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,38}[a-z0-9])?", args.run_name):
        parser.error("--run-name must be 1–40 lowercase letters, digits, or hyphens and start and end with a letter or digit")
    if args.controlled_imports and args.run_name is not None:
        jobs = (args.alerts + args.batch_size - 1) // args.batch_size
        if len(f"source-importer-{args.run_name}-{jobs}") > 63:
            parser.error("--run-name is too long for the controlled importer job names")

    try:
        # Give each invocation its own directory so earlier results stay available.
        args.output_dir.mkdir(parents=True, exist_ok=True)
        if args.run_name is None:
            directory = Path(tempfile.mkdtemp(prefix="run-", dir=args.output_dir))
        else:
            directory = args.output_dir / args.run_name
            directory.mkdir(mode=0o700)

        benchmark = Benchmark(args, directory)

        print(f"Run artifacts: {directory}", flush=True)
        try:
            exit_code = run_and_report(benchmark)
        finally:
            benchmark.save_summary()

        if args.cleanup and exit_code == 0:
            try:
                benchmark.cleanup()
            except KeyboardInterrupt:
                benchmark.summary["cleanup_status"] = "interrupted"
                exit_code = 130
            except (BenchmarkError, OSError, subprocess.SubprocessError) as error:
                detail = error_message(error)
                benchmark.summary.update(cleanup_status="failed", cleanup_error=detail)
                print(f"fastdb-bench: cleanup failed: {detail}", file=sys.stderr)
                exit_code = 1
            else:
                benchmark.sample_storage_after_cleanup()
                exit_code = report_run(benchmark)
            finally:
                benchmark.save_summary()
    except OSError as error:
        print(f"fastdb-bench: {error}", file=sys.stderr)
        return 1
    if exit_code == 0 and benchmark.summary.get("query_benchmark", {}).get("status") == "failed":
        return 1
    if exit_code == 0:
        print(f"Ingestion observed. Logs, plots, and summary saved in {directory}.")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
