"""Parse FASTDB ingestion logs and plot benchmark timings."""

import datetime as dt
import json
from pathlib import Path
import re
from typing import NamedTuple, Optional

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
_WRITE_STEPS = ("inserting ", "upserting ", "committing ", "commiting ",
                "updating diasource_import_time", "aggregating cutouts to mongo")


class ImporterBatch(NamedTuple):
    duration: float
    sources: Optional[int]
    write: Optional[float]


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
    """Yield completed batches with timing for explicitly logged write steps."""
    current_collection = None
    start = None
    for timestamp, message in entries:
        if message.startswith("Importing from ") and message.endswith("*..."):
            current_collection = message[len("Importing from "):-4]
            start = None
        elif message.startswith("Importing from ") and " to " in message:
            start = timestamp if collection is None or current_collection == collection else None
            inserted = staged = None
            write_start = write_seconds = None
        elif start is not None:
            # Each write marker describes the work up to the next log entry.
            if write_start is not None:
                write_seconds = (write_seconds or 0) + (timestamp - write_start).total_seconds()
            step = message.lstrip(" .").lower()
            write_start = timestamp if step.startswith(_WRITE_STEPS) else None
            sources = _SOURCE_COUNT.search(message)
            rows = _STAGED_COUNT.search(message)
            if sources:
                inserted = int(sources[1])
            if rows:
                staged = int(rows[1])
            if message == "Done.":
                yield ImporterBatch((timestamp - start).total_seconds(),
                                    inserted if inserted is not None else staged, write_seconds)
                start = None


def parse_sourceimporter_batch(text, batchlength_s=5*60):
    """Return a completed batch's duration scaled to 50,000 imported sources."""
    # Retain the historical signature. The elapsed time comes from log timestamps.
    batch = next(_importer_batches(_importer_entries(text)), None)
    return 50000 * batch.duration / batch.sources if batch and batch.sources else 0


def parse_sourceimporter_logs(filename):
    """Return overall importer runtime and normalized durations for completed batches."""
    entries = list(_importer_entries(Path(filename).read_text(encoding="utf-8")))
    total = next(_importer_runtimes(reversed(entries)), None)
    batches = [50000 * batch.duration / batch.sources if batch.sources else 0
               for batch in _importer_batches(entries)]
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
        import_batches.extend(batch for batch in _importer_batches(entries, collection) if batch.sources != 0)

    if not (broker or job_times or import_batches):
        return {
            "report_status": "unavailable",
            "report_reason": "No recognized broker or importer timing entries.",
        }

    query_path = directory / "query-benchmark.json"
    queries = json.loads(query_path.read_text(encoding="utf-8")) if query_path.exists() else None
    disk_path = directory / "disk-usage.json"
    disk = json.loads(disk_path.read_text(encoding="utf-8")) if disk_path.exists() else None
    layout = [["broker", "store"], [[["rate", "duration"]], "batch"]]
    side_panels = bool(queries is not None or disk is not None)
    if side_panels:
        layout[0].append("queries" if queries is not None else "disk")
        layout[1].append("disk" if disk is not None else "queries")
    figure = Figure(figsize=(15 if side_panels else 12, 8), layout="constrained")
    FigureCanvasAgg(figure)
    panels = figure.subplot_mosaic(layout, width_ratios=[1, 1, 0.65] if side_panels else None)
    broker_ax, store_ax = panels["broker"], panels["store"]
    rate_ax, duration_ax, batch_ax = panels["rate"], panels["duration"], panels["batch"]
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
    rate_ax.set(title=f"Capacity in {observing_hours} hours", ylabel="Million alerts")
    duration_ax.set(title=f"Time for {rubin_target_millions}M alerts", ylabel="Hours")
    rate_ax.axhline(rubin_target_millions, color="tab:gray", linestyle="--",
                    label=f"Rubin target ({rubin_target_millions}M)")
    duration_ax.axhline(observing_hours, color="tab:gray", linestyle="--",
                        label=f"Observing window ({observing_hours} h)")
    rate_ax.legend(fontsize="small")
    if broker and job_times:
        # Add the measured work at both stages, following the historical VM estimate.
        broker_seconds = sum(parse) + sum(wrangle) + sum(store)
        importer_seconds = sum(job_times)
        active_seconds = broker_seconds + importer_seconds
        timed_alerts = sum(counts)
        if active_seconds > 0 and timed_alerts > 0:
            millions_per_hour = timed_alerts / active_seconds * 3600 / 1e6
            estimated_millions = millions_per_hour * observing_hours
            bars = rate_ax.bar(["This run"], [estimated_millions], width=0.5)
            rate_ax.bar_label(bars, fmt="%.2f", padding=3)
            rate_ax.margins(y=0.15)
            hours_scale = rubin_target_millions * 1e6 / timed_alerts / 3600
            broker_hours = broker_seconds * hours_scale
            importer_hours = importer_seconds * hours_scale
            duration_ax.bar(["This run"], [broker_hours], width=0.5, color="tab:blue",
                            label=f"Broker → MongoDB ({broker_hours:.1f} h)")
            bars = duration_ax.bar(["This run"], [importer_hours], width=0.5, bottom=broker_hours,
                                   color="tab:orange", label=f"MongoDB → PostgreSQL ({importer_hours:.1f} h)")
            duration_ax.bar_label(bars, labels=[f"{broker_hours + importer_hours:.1f} h"], padding=3)
            duration_ax.margins(y=0.3)
    duration_ax.legend(fontsize="x-small")
    if not rate_ax.containers:
        for axis in (rate_ax, duration_ax):
            axis.text(0.5, 0.5, "Requires broker and importer timings",
                      ha="center", transform=axis.transAxes)

    write_ax = batch_ax
    if import_batches:
        indices = range(1, len(import_batches) + 1)
        totals = [batch.duration for batch in import_batches]
        writes = [batch.write if batch.write is not None else np.nan for batch in import_batches]
        compute = [batch.duration - batch.write if batch.write is not None else np.nan
                   for batch in import_batches]
        has_write_timings = any(batch.write is not None for batch in import_batches)
        if has_write_timings:
            low_max = max(np.nanmax(writes), 0.001)
            high_min = min(min(totals), np.nanmin(compute))
            # Keep the ordinary axis when a break would hide any measured point.
            if low_max * 3 < high_min:
                grid = batch_ax.get_subplotspec().subgridspec(2, 1, height_ratios=[2, 1], hspace=0.08)
                batch_ax.remove()
                batch_ax = figure.add_subplot(grid[0])
                write_ax = figure.add_subplot(grid[1], sharex=batch_ax)
                write_ax.set_ylim(0, low_max * 1.2)
                high_padding = max((max(totals) - high_min) * 0.15, high_min * 0.02)
                batch_ax.set_ylim(max(high_min * 0.8, high_min - high_padding), max(totals) + high_padding)
                batch_ax.spines["bottom"].set_visible(False)
                write_ax.spines["top"].set_visible(False)
                batch_ax.tick_params(axis="x", bottom=False, labelbottom=False)
                for axis, y in ((batch_ax, 0), (write_ax, 1)):
                    axis.plot([0, 1], [y, y], linestyle="none", color="black", clip_on=False,
                              marker=[(-1, -0.5), (1, 0.5)], markersize=8,
                              transform=axis.transAxes)

        total_line, = batch_ax.plot(indices, totals, color="tab:blue", marker=".", label="Total")
        if has_write_timings:
            compute_line, = batch_ax.plot(indices, compute, "--", color="tab:green", marker=".",
                                          label="Compute and reads")
            write_line, = write_ax.plot(indices, writes, "--", color="tab:orange", marker=".",
                                        label="Logged writes")
            batch_ax.legend(handles=[total_line, compute_line, write_line], fontsize="small")
        batch_ax.margins(y=0.2)
        for index, batch in zip(indices, import_batches):
            label = f"{batch.sources:,}" if batch.sources is not None else "n/a"
            batch_ax.annotate(label, (index, batch.duration), xytext=(0, 5),
                              textcoords="offset points", ha="center", fontsize="small")
    else:
        batch_ax.text(0.5, 0.5, "No nonempty batches with verbose importer timings",
                      ha="center", wrap=True, transform=batch_ax.transAxes)
    batch_ax.set(title="MongoDB → PostgreSQL", ylabel="Batch duration (s)")
    write_ax.set_xlabel("Importer batch (labels show source counts)")
    write_ax.xaxis.set_major_locator(ticker.MaxNLocator(integer=True))

    if queries is not None:
        query_ax = panels["queries"]
        version = queries.get("processing_version")
        query_ax.set_title("FASTDB API query benchmark" if version or queries["status"] != "completed"
                           else "PostgreSQL query benchmark")
        query_ax.set_axis_off()
        if queries["status"] == "completed":
            counts = "\n".join(f"{table}: {count:,}" for table, count in queries["table_rows"].items())
            cone, topic = queries["cone"], queries["topic"]
            heading = f"Visible rows in {version}" if version else "Table rows before cleanup"
            details = (f"{heading}\n{counts}\n\n"
                       f"Cone search ({cone['radius_arcmin']} arcmin)\n"
                       f"{cone['seconds']:.4g} s  ·  {cone['rows']:,} returned\n\n"
                       f"Topic: {topic['name']}\n{topic['seconds']:.4g} s  ·  {topic['rows']:,} returned")
        elif queries["status"] == "skipped":
            details = "Query benchmark skipped.\nNo FASTDB API credentials were found."
        else:
            details = "Queries did not complete.\nSee summary.json for details."
        query_ax.text(0.05, 0.95, details, transform=query_ax.transAxes, va="top", linespacing=1.6)

    if disk is not None:
        disk_ax = panels["disk"]
        disk_ax.set_title("Database filesystems", loc="left")
        disk_ax.set_axis_off()
        lines = []
        for database in ("postgres", "mongodb"):
            record = disk[database]
            first, last = record["before"], record["after"]
            lines.append("PostgreSQL" if database == "postgres" else "MongoDB")
            for label, value, unit in (("Free before", first.get("available_bytes"), "GiB"),
                                       ("Free after ingestion", last.get("available_bytes"), "GiB"),
                                       ("Net used", record["used_bytes"], "MiB")):
                scale = 2**30 if unit == "GiB" else 2**20
                lines.append(f"{label}: {value / scale:.2f} {unit}" if value is not None else f"{label}: n/a")
            if "after_cleanup" in record:
                available = record["after_cleanup"].get("available_bytes")
                lines.append(f"Free after cleanup: {available / 2**30:.2f} GiB"
                             if available is not None else "Free after cleanup: n/a")
            lines.append("")
        if disk.get("cleanup_enabled") is False:
            lines.append("No cleanup")
        lines.append("Shared disks may repeat")
        disk_ax.text(0.05, 0.95, "\n".join(lines), transform=disk_ax.transAxes, va="top", linespacing=1.4)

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
