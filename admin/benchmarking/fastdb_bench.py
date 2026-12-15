"""Parse fastdb-bench options and write the outcome of a single run."""

import argparse
from pathlib import Path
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


def main(argv=None):
    """Run the benchmark and return the process exit status."""
    parser = argparse.ArgumentParser(
        prog="fastdb-bench",
        description="Run a FASTDB ingestion benchmark and save logs, timing plots, and a summary.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--alerts", required=True, type=positive_int, help="number of alerts to generate")
    parser.add_argument("--batch-size", type=positive_int, help="number of alerts LASS generates before each publish")
    parser.add_argument("--cleanup", action=argparse.BooleanOptionalAction, default=True,
                        help="delete this run's ingested alerts from an approved Kubernetes installation")
    parser.add_argument("--context", default="default", help="Kubernetes context for the FASTDB installation")
    parser.add_argument("--namespace", required=True, help="namespace of the FASTDB installation")
    parser.add_argument("--timeout", type=positive_int, default=1200, help="benchmark timeout in seconds")
    parser.add_argument("--output-dir", type=Path, default=Path("benchmark-results"), help="parent directory for run results")
    args = parser.parse_args(argv)
    if args.batch_size is not None and args.batch_size > args.alerts:
        parser.error("--batch-size must be at most --alerts")

    try:
        # Give each invocation its own directory so earlier results stay available.
        args.output_dir.mkdir(parents=True, exist_ok=True)
        directory = Path(tempfile.mkdtemp(prefix="run-", dir=args.output_dir))

        benchmark = Benchmark(args, directory)

        print(f"Run artifacts: {directory}", flush=True)
        exit_code = 0
        try:
            benchmark.run()
        except KeyboardInterrupt:
            benchmark.summary.update(status="interrupted", error="Interrupted by user.")
            exit_code = 130
        except (BenchmarkError, OSError, subprocess.SubprocessError, ValueError,
                KeyError, StopIteration, yaml.YAMLError) as error:
            detail = str(error) or type(error).__name__
            if isinstance(error, subprocess.CalledProcessError) and error.stderr:
                detail = f"{detail}\n{error.stderr.strip()}"
            benchmark.summary["error"] = detail
            print(f"fastdb-bench: {detail}", file=sys.stderr)
            exit_code = 1
        finally:
            try:
                if (directory / "source-importer").exists() and exit_code != 130:
                    from performancestats import plot_run

                    benchmark.summary.update(plot_run(directory, benchmark.summary.get("lass_collection")))
                    if benchmark.summary["report_status"] == "unavailable":
                        print(f"fastdb-bench: {benchmark.summary['report_reason']}", file=sys.stderr)
                        exit_code = 1
            except KeyboardInterrupt:
                benchmark.summary["report_status"] = "interrupted"
                exit_code = 130
            except (ImportError, OSError, RuntimeError, ValueError) as error:
                detail = str(error) or type(error).__name__
                benchmark.summary.update(report_status="failed", report_error=detail)
                print(f"fastdb-bench: could not generate timing plots: {detail}", file=sys.stderr)
                exit_code = 1
            finally:
                benchmark.save_summary()
        if args.cleanup and exit_code == 0:
            try:
                benchmark.cleanup()
            except KeyboardInterrupt:
                benchmark.summary["cleanup_status"] = "interrupted"
                exit_code = 130
            except (BenchmarkError, OSError, subprocess.SubprocessError) as error:
                detail = getattr(error, "stderr", None) or str(error)
                benchmark.summary.update(cleanup_status="failed", cleanup_error=detail.strip())
                print(f"fastdb-bench: cleanup failed: {detail.strip()}", file=sys.stderr)
                exit_code = 1
            finally:
                benchmark.save_summary()
    except OSError as error:
        print(f"fastdb-bench: {error}", file=sys.stderr)
        return 1
    if exit_code == 0:
        print(f"Ingestion observed. Logs, plots, and summary saved in {directory}.")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
