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
        description="Run a FASTDB ingestion benchmark and save logs and a run summary.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--alerts", required=True, type=positive_int, help="number of alerts to generate")
    parser.add_argument("--context", default="default", help="Kubernetes context for the FASTDB installation")
    parser.add_argument("--namespace", required=True, help="namespace of the FASTDB installation")
    parser.add_argument("--timeout", type=positive_int, default=1200, help="benchmark timeout in seconds")
    parser.add_argument("--output-dir", type=Path, default=Path("benchmark-results"), help="parent directory for run results")
    args = parser.parse_args(argv)

    try:
        # Give each invocation its own directory so earlier results stay available.
        args.output_dir.mkdir(parents=True, exist_ok=True)
        directory = Path(tempfile.mkdtemp(prefix="run-", dir=args.output_dir))

        benchmark = Benchmark(args, directory)

        print(f"Run artifacts: {directory}", flush=True)
        try:
            benchmark.run()
        except KeyboardInterrupt:
            benchmark.summary.update(status="interrupted", error="Interrupted by user.")
            return 130
        except (BenchmarkError, OSError, subprocess.SubprocessError, ValueError,
                KeyError, StopIteration, yaml.YAMLError) as error:
            detail = str(error) or type(error).__name__
            benchmark.summary["error"] = detail
            print(f"fastdb-bench: {detail}", file=sys.stderr)
            return 1
        finally:
            # Attempt to write the summary even if the run fails or is interrupted.
            benchmark.save_summary()
    except OSError as error:
        print(f"fastdb-bench: {error}", file=sys.stderr)
        return 1
    print(f"Ingestion observed. Raw logs and summary saved in {directory}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
