"""Parse FASTDB ingestion logs and plot benchmark timings."""

import datetime as dt
from pathlib import Path
import re

import matplotlib.pyplot as plt
from matplotlib import ticker
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
import numpy as np


_HANDLING = re.compile(r"Handling (\d+) messages;")
_BROKER_TIME = re.compile(r"\.\.\.(parse|wrangle|store) time: (\d+(?:\.\d+)?)")
_LOG_ENTRY = re.compile(
    r"\[(\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?) - (?:DEBUG|INFO|WARNING|ERROR)\] - (.*)"
)
_IMPORT_TIME = re.compile(r"Time to import: (\d+(?:\.\d+)?) seconds")
_SOURCE_COUNT = re.compile(r"\.\.\.inserted (\d+) sources\b")
_STAGED_COUNT = re.compile(r"\.\.\.wrote (\d+) rows to temp_diasource_import\b")


def _consumer_batches(text):
    """Read complete broker batches without depending on cache rows or batch size."""
    batches = []
    count = None
    times = {}
    for line in text.splitlines():
        handling = _HANDLING.search(line)
        if handling:
            count = int(handling[1])
            times = {}
            continue
        timing = _BROKER_TIME.search(line)
        if count is not None and timing:
            times[timing[1]] = float(timing[2])
            if len(times) == 3:
                batches.append((count, times["parse"], times["wrangle"], times["store"]))
                count = None
    return batches


def parse_consumer_logs(filename):
    """Return the parse, wrangle, and store duration series in seconds."""
    batches = _consumer_batches(Path(filename).read_text(encoding="utf-8"))
    return tuple([batch[index] for batch in batches] for index in (1, 2, 3))


def _importer_entries(text):
    """Read FASTDB log messages, including logs prefixed by kubectl timestamps."""
    for line in text.splitlines():
        match = _LOG_ENTRY.search(line)
        if match:
            # Prefer Kubernetes' timestamp for ordering logs across pods.
            timestamp = line[:match.start()].strip() or match[1]
            # Python 3.9 accepts microseconds, while Kubernetes can emit nanoseconds.
            timestamp = re.sub(r"\.(\d+)", lambda part: "." + part[1][:6].ljust(6, "0"), timestamp, count=1)
            timestamp = dt.datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=dt.timezone.utc)
            yield timestamp, match[2]


def _importer_batches(entries, collection=None):
    """Yield durations and source counts for finished batches in the selected collection."""
    current_collection = None
    start = None
    for timestamp, message in entries:
        if message.startswith("Importing from ") and message.endswith("*..."):
            current_collection = message[len("Importing from "):-4]
            start = None
        elif message.startswith("Importing from ") and " to " in message:
            start = timestamp if collection is None or current_collection == collection else None
            inserted = staged = None
        elif start is not None:
            sources = _SOURCE_COUNT.search(message)
            rows = _STAGED_COUNT.search(message)
            if sources:
                inserted = int(sources[1])
            if rows:
                staged = int(rows[1])
            if message == "Done.":
                yield (timestamp - start).total_seconds(), inserted if inserted is not None else staged
                start = None


def parse_sourceimporter_batch(text, batchlength_s=5*60):
    """Return a completed batch's duration scaled to 50,000 imported sources."""
    # Retain the historical signature. The elapsed time comes from log timestamps.
    elapsed, count = next(_importer_batches(_importer_entries(text)), (0, 0))
    return 50000 * elapsed / count if count else 0


def parse_sourceimporter_logs(filename):
    """Return overall importer runtime and normalized durations for completed batches."""
    entries = list(_importer_entries(Path(filename).read_text(encoding="utf-8")))
    total = next(_importer_runtimes(reversed(entries)), None)
    batches = [50000 * elapsed / count if count else 0
               for elapsed, count in _importer_batches(entries)]
    return total, batches


def _importer_runtimes(entries):
    """Yield the summary runtime from each completed importer invocation."""
    for _, message in entries:
        match = _IMPORT_TIME.fullmatch(message)
        if match:
            yield float(match[1])


def plot_run(directory, collection, alert_count=None):
    """Save a headless timing report for all broker batches and captured importer jobs."""
    broker_log = directory / "brokerconsumer-counts.log"
    broker = _consumer_batches(broker_log.read_text(encoding="utf-8")) if broker_log.exists() else []
    logs = []
    for path in (directory / "source-importer").glob("*.log"):
        entries = list(_importer_entries(path.read_text(encoding="utf-8")))
        if entries:
            logs.append((entries[0][0], path.name, entries))
    logs.sort()

    job_times = []
    import_batches = []
    for _, _, entries in logs:
        job_times.extend(_importer_runtimes(entries))
        import_batches.extend(batch for batch in _importer_batches(entries, collection) if batch[1] != 0)

    if not (broker or job_times or import_batches):
        return {
            "report_status": "unavailable",
            "report_reason": "No recognized broker or importer timing entries.",
        }

    figure = Figure(figsize=(12, 8), layout="constrained")
    FigureCanvasAgg(figure)
    broker_ax, store_ax, rate_ax, batch_ax = figure.subplots(2, 2).flat
    title = f"FASTDB ingestion timings · {directory.name}"
    if alert_count is None and broker:
        alert_count = sum(batch[0] for batch in broker)
    if alert_count is not None:
        title += f" · {alert_count:,} alerts"
    figure.suptitle(title)
    broker_ax.set(title="Kafka → MongoDB", xlabel="Cumulative alerts handled",
                  ylabel="Batch duration (s, log scale)", yscale="log")
    store_ax.set(title="Broker → MongoDB write times", xlabel="Batch duration (s)", ylabel="Batches")
    if broker:
        counts, parse, wrangle, store = zip(*broker)
        x = np.cumsum(counts)
        for values, label in ((parse, "Parse"), (wrangle, "Wrangle"), (store, "Store")):
            # Timings rounded to zero have no position on a logarithmic axis.
            positive_times = np.ma.masked_less_equal(values, 0)
            broker_ax.plot(x, positive_times, label=label,
                           marker="." if positive_times.count() == 1 else None)
        broker_ax.legend()
        cutoff = float(np.percentile(store, 99))
        # Leave room to draw a histogram when every recorded duration is zero.
        upper = cutoff if cutoff > 0 else 1e-6
        visible = [duration for duration in store if duration <= cutoff]
        store_ax.hist(visible, bins=min(50, len(visible)), range=(0, upper))
        store_ax.set(xlim=(0, upper),
                     title=f"Broker → MongoDB write times\n{len(store):,} total batches · max: {max(store):.6g} s",
                     xlabel="Batch duration (s, through 99th percentile)")
    else:
        for axis in (broker_ax, store_ax):
            axis.text(0.5, 0.5, "No complete broker timings", ha="center", transform=axis.transAxes)

    observing_hours = 10
    rubin_target_millions = 7
    rate_ax.set(title=f"Estimated Rubin daily capacity ({observing_hours}-hour night)",
                ylabel="Million alerts per observing night")
    if broker and job_times:
        # Add the measured work at both stages, following the historical VM estimate.
        active_seconds = sum(parse) + sum(wrangle) + sum(store) + sum(job_times)
        if active_seconds > 0:
            estimated_millions = sum(counts) / active_seconds * observing_hours * 3600 / 1e6
            bars = rate_ax.bar(["This run", "Rubin target"], [estimated_millions, rubin_target_millions],
                               color=["tab:blue", "tab:gray"])
            rate_ax.bar_label(bars, fmt="%.2f", padding=3)
            rate_ax.margins(y=0.15)
    if not rate_ax.containers:
        rate_ax.text(0.5, 0.5, "Requires broker and importer timings",
                     ha="center", transform=rate_ax.transAxes)

    batch_ax.set(title="MongoDB → PostgreSQL", xlabel="Importer batch (labels show source counts)",
                 ylabel="Batch duration (s)")
    if import_batches:
        durations, counts = zip(*import_batches)
        indices = range(1, len(import_batches) + 1)
        batch_ax.plot(indices, durations, marker=".")
        batch_ax.margins(y=0.2)
        for index, duration, count in zip(indices, durations, counts):
            label = f"{count:,}" if count is not None else "n/a"
            batch_ax.annotate(label, (index, duration), xytext=(0, 5),
                              textcoords="offset points", ha="center", fontsize="small")
    else:
        batch_ax.text(0.5, 0.5, "No nonempty batches with verbose importer timings",
                      ha="center", wrap=True, transform=batch_ax.transAxes)
    batch_ax.xaxis.set_major_locator(ticker.MaxNLocator(integer=True))

    output = directory / "ingestion-timings.pdf"
    figure.savefig(output)
    return {
        "report_status": "generated" if broker and (job_times or import_batches) else "partial",
        "report_file": output.name,
        "broker_timing_batches": len(broker),
        "importer_timed_invocations": len(job_times),
        "importer_timing_batches": len(import_batches),
    }


def milliontest(
    laptoplog='logs/brokerpoll_counts_LASS-may13.log',
    brokerpollog='logs/brokerpoll_counts_LASS-aug25.log',
    sourceimporterlog='logs/source-importer-aug25.part2.log'
):
    """Reproduce the historical laptop and VM comparison from saved logs."""
    # Laptop log
    parse_ts, wrangle_ts, store_ts = parse_consumer_logs(laptoplog)
    laptop_means = [ # for alerts in batches of 10
        np.mean(parse_ts),
        np.mean(wrangle_ts),
        np.mean(store_ts)
    ]

    parse_ts, wrangle_ts, store_ts = parse_consumer_logs(brokerpollog)
    vm_means = [ # for alerts in batches of 10
        np.mean(parse_ts),
        np.mean(wrangle_ts),
        np.mean(store_ts)
    ]

    time_to_import, batchtimes = parse_sourceimporter_logs(sourceimporterlog) # seconds
    vm_totalalerts = len(parse_ts)*10
    vm_alertrate = 1 / ((sum(vm_means)/10) + (time_to_import/vm_totalalerts)) # alerts/s
    vm_dailyrate = vm_alertrate * (60*60*24)  # alerts/day

    laptop_alertrate = 10/(2*sum(laptop_means)) # alerts/s
    laptop_dailyrate = laptop_alertrate * (60*60*24)
    print(vm_totalalerts, 'total alerts.')
    print(int(vm_alertrate), 'alerts/s on VM')
    print(int(vm_dailyrate), "alerts/day on VM")
    print(int(laptop_alertrate), "alerts/s on laptop")
    print(int(laptop_dailyrate), "alerts/day on laptop")

    fig, axs = plt.subplot_mosaic(
        """
        CSSS
        ABRD
        """,
        figsize=(16,9),
        layout='constrained',
        width_ratios=[0.3, 0.2, 0.2, 0.3]
    )
    fig.suptitle(f"Preliminary FASTDB Benchmarking Tests (Broker → Mongo Cache → Postgres) \n{vm_totalalerts} alerts")
    axs['A'].bar(
        ['Parse Time', 'Wrangle Time', 'Store Time'],
        vm_means,
        label='Arbutus VM on HDD'
    )
    axs['A'].bar(
        ['Parse Time', 'Wrangle Time', 'Store Time'],
        laptop_means,
        label='Macbook Air M2, SSD drive, local test'
    )
    axs['A'].set_ylabel("Average Ingestion Time (s)")
    axs['A'].legend()
    axs['A'].set_title("Broker → Mongo cache")

    axs['B'].bar(
        ['Laptop', 'VM'],
        [laptop_alertrate, vm_alertrate]
    )
    axs['B'].set_ylabel("Estimated alert rate (alerts/s)")
    axs['B'].axhline(y=700, c='y', linestyle='-.', label='approx average rate')
    axs['B'].axhline(y=1400, c='r', linestyle='-.', label='peak rate')
    axs['B'].legend()

    axs['R'].bar(
        ['Laptop', 'VM'],
        [laptop_dailyrate, vm_dailyrate]
    )
    axs['R'].yaxis.set_major_formatter(ticker.ScalarFormatter(useMathText=True))
    axs['R'].ticklabel_format(axis='y', style='sci', scilimits=(6,6))
    axs['R'].set_ylabel("Estimated daily rate (alerts/24h)")
    axs['R'].axhline(y=7000000, linestyle='-.', c='r', label='Expected Rubin Daily Rate')
    axs['R'].legend()

    axs['C'].plot(parse_ts, alpha=0.3)
    axs['C'].plot(wrangle_ts, alpha=0.3)
    axs['C'].plot(store_ts, c='r', alpha=0.3)

    # smooth
    step = 500
    # Pad the historical sample to match the original smoothing window.
    store_ts_smth = store_ts + [0]*10
    wrangle_ts_smth = wrangle_ts + [0]*10
    parse_ts_smth = parse_ts + [0]*10

    for crv, c, lbl in zip(
        [parse_ts_smth, wrangle_ts_smth, store_ts_smth],
        ['tab:blue', 'tab:orange', 'r'],
        ['parse time', 'wrangle time', 'store time']
    ):
        axs['C'].plot(
            np.arange(0, 1e5, step=step),
            np.reshape(crv, (len(crv)//step, step)).mean(axis=1),
            c=c, alpha=1,
            label=lbl
        )

    axs['C'].set_yscale('log')
    axs['C'].set_xlabel("alert batch (10 alerts each)")
    axs['C'].set_ylabel("Time (s)")
    axs['C'].set_title("Broker → Mongo cache ")
    axs['C'].legend()

    batchtimes = np.array(batchtimes)
    axs['S'].set_title("Mongo cache → Postgres")
    axs['S'].set_xlabel("batch # (~50,000 alerts each)")
    axs['S'].set_ylabel("Ingestion Time (minutes; normalized)")
    axs['S'].plot(batchtimes[batchtimes>0]/60, marker='o', linestyle='--')
    axs['S'].plot(15*np.log(range(15+len(batchtimes[batchtimes>0]))), label='log(N)?')
    axs['S'].plot(2.9*np.array(range(len(batchtimes[batchtimes>0]))), label='N?', c='r')
    axs['S'].legend()

    axs['D'].hist(store_ts, label='VM Store Time', bins=1000)
    print(f"{max(store_ts) = }, {min(store_ts) = }")
    axs['D'].set_xlim(0, 1)
    axs['D'].legend()
    axs['D'].set_xlabel("Times (s)")
    axs['D'].set_yscale('log')
    axs['D'].set_title("Time Distribution")

    plt.show()
    plt.close()


def hundredktest():
    """Reproduce the historical 100,000-alert comparison from its original logs."""
    parse_ts, wrangle_ts, store_ts = parse_consumer_logs('logs/brokerpoll_counts_LASS-may13.log')
    laptop_means = [ # for alerts in batches of 10
        np.mean(parse_ts),
        np.mean(wrangle_ts),
        np.mean(store_ts)
    ]

    parse_ts, wrangle_ts, store_ts = parse_consumer_logs('logs/brokerpoll_counts_LASS-aug10.log')
    vm_means = [ # for alerts in batches of 10
        np.mean(parse_ts),
        np.mean(wrangle_ts),
        np.mean(store_ts)
    ]

    time_to_import, _ = parse_sourceimporter_logs('logs/sourceimporter-aug10.log') # seconds
    vm_totalalerts = len(parse_ts)*10
    vm_alertrate = 1 / ((sum(vm_means)/10) + (time_to_import/vm_totalalerts)) # alerts/s
    vm_dailyrate = vm_alertrate * (60*60*24)  # alerts/day

    laptop_alertrate = 10/(2*sum(laptop_means)) # alerts/s
    laptop_dailyrate = laptop_alertrate * (60*60*24)
    print(int(vm_alertrate), 'alerts/s on VM')
    print(int(vm_dailyrate), "alerts/day on VM")
    print(int(laptop_alertrate), "alerts/s on laptop")
    print(int(laptop_dailyrate), "alerts/day on laptop")

    fig, axs = plt.subplot_mosaic(
        """
        CBD
        ARD
        """,
        figsize=(16,9),
        layout='constrained',
        width_ratios=[0.4, 0.4, 0.2]
    )
    fig.suptitle(f"Preliminary FASTDB Benchmarking Tests (Broker → Mongo Cache → Postgres) \n{vm_totalalerts} alerts")
    axs['A'].bar(
        ['Parse Time', 'Wrangle Time', 'Store Time'],
        vm_means,
        label='Arbutus VM on HDD'
    )
    axs['A'].bar(
        ['Parse Time', 'Wrangle Time', 'Store Time'],
        laptop_means,
        label='Macbook Air M2, SSD drive, local test'
    )
    axs['A'].set_ylabel("Average Ingestion Time (s)")
    axs['A'].legend()
    axs['A'].set_title("Broker → Mongo cache")

    axs['B'].bar(
        ['Laptop', 'VM'],
        [laptop_alertrate, vm_alertrate]
    )
    axs['B'].set_ylabel("Estimated alert rate (alerts/s)")
    axs['B'].axhline(y=700, c='y', linestyle='-.', label='approx average rate')
    axs['B'].axhline(y=1400, c='r', linestyle='-.', label='peak rate')
    axs['B'].legend()

    axs['R'].bar(
        ['Laptop', 'VM'],
        [laptop_dailyrate, vm_dailyrate]
    )
    axs['R'].yaxis.set_major_formatter(ticker.ScalarFormatter(useMathText=True))
    axs['R'].ticklabel_format(axis='y', style='sci', scilimits=(6,6))
    axs['R'].set_ylabel("Estimated daily rate (alerts/24h)")
    axs['R'].axhline(y=7000000, linestyle='-.', c='r', label='Expected Rubin Daily Rate')
    axs['R'].legend()

    axs['C'].plot(parse_ts, alpha=0.3)
    axs['C'].plot(wrangle_ts, alpha=0.3)
    axs['C'].plot(store_ts, c='r', alpha=0.3)

    # smooth
    step = 100
    store_ts_smth = store_ts
    wrangle_ts_smth = wrangle_ts
    parse_ts_smth = parse_ts

    for crv, c, lbl in zip(
        [parse_ts_smth, wrangle_ts_smth, store_ts_smth],
        ['tab:blue', 'tab:orange', 'r'],
        ['parse time', 'wrangle time', 'store time']
    ):
        axs['C'].plot(
            np.arange(0, 1e4, step=step),
            np.reshape(crv, (len(crv)//step, step)).mean(axis=1),
            c=c, alpha=1,
            label=lbl
        )

    axs['C'].set_yscale('log')
    axs['C'].set_xlabel("alert batch (10 alerts each)")
    axs['C'].set_ylabel("Time (s)")
    axs['C'].set_title("Broker → Mongo cache")
    axs['C'].legend()

    axs['D'].hist(store_ts, label='VM Store Time', bins=1000)
    print(f"{max(store_ts) = }, {min(store_ts) = }")
    axs['D'].set_xlim(0, 1)
    axs['D'].legend()
    axs['D'].set_xlabel("Times (s)")
    axs['D'].set_yscale('log')
    axs['D'].set_title("Time Distribution")

    plt.show()
    plt.close()

if __name__ == "__main__":
    milliontest()
