import argparse
from pathlib import Path
import sys


def positive_int(value):
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("expected a positive integer") from None
    if number <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="fastdb-bench",
        description="Run a FASTDB ingestion benchmark and generate its report.",
        epilog="Scaffold only. Benchmark execution and reporting are pending.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--alerts", required=True, type=positive_int, help="number of alerts to generate")
    parser.add_argument("--context", default="default", help="Kubernetes context for the FASTDB installation")
    parser.add_argument("--namespace", required=True, help="namespace of the FASTDB installation")
    parser.add_argument("--timeout", type=positive_int, default=1200, help="benchmark timeout in seconds")
    parser.add_argument("--output-dir", type=Path, default=Path("benchmark-results"), help="parent directory for run results")
    parser.parse_args(argv)

    print("fastdb-bench: benchmark execution and reporting are not implemented yet.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
