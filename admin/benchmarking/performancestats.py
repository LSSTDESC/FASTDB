import re
import matplotlib.pyplot as plt
from matplotlib import ticker
import numpy as np
import datetime as dt

def parse_sourceimporter_batch(text, batchlength_s=5*60):
    import_ptrn = r'\[(.*)\] - (Importing \w*|Done)+'
    steps_ptrn  = r'\[(.*)\].+\.\.\.(.+)'
    batchlines = text.split('\n')

    batch_starttime = dt.datetime.fromisoformat(batchlines[1].split(' - ')[0][1:])
    batch_endtime = dt.datetime.fromisoformat(batchlines[-1].split(' - ')[0][1:])
    batchtime = (batch_endtime - batch_starttime).seconds
    batchsize = int(re.findall(r'wrote (\d*) rows', batchlines[3])[0])
    batchrate = batchsize / batchtime
    norm_batchtime = 0 if batchsize <= 0 else 50000 * batchtime / (batchsize)

    importtimes = re.findall(import_ptrn, text)
    steptimes   = re.findall(steps_ptrn, text)
    # print(importtimes)
    # print(steptimes)
    # return importtimes, steptimes

    print(batchtime, batchsize, batchrate, norm_batchtime)
    return norm_batchtime

def parse_sourceimporter_logs(filename):
    batchpattern = r'(Importing from 2026(.*?)Done)'
    batchtimes = []
    with open(filename, 'r+') as f:
        text = f.read()
        batchlength = text.split('\n')[1].split(' minute')[0][-1] # minutes

        batches = re.findall(batchpattern, text, flags=re.S) # batches[0][0] is a batch
        for batch in batches:
            batchtimes.append(parse_sourceimporter_batch(batch[0]))

    # exit()
    time_to_import = 0
    with open(filename, 'r+') as f:
        lines = f.readlines()
        time_to_import = float(lines[-1].split('import: ')[-1].split(' seconds')[0])

    return (
        time_to_import,
        batchtimes
    )

def parse_consumer_logs(filename):
    log_pattern = (
        r'(\d{4}-\d{2}-\d{2})\s(\d{2}:\d{2}:\d{2}).+Handling.'
        r'(\d+).+(?:\n.+){9}\n.+:\s(\d\.\d+)\n.+:\s(\d\.\d+)\n.+:\s(\d\.\d+)'
    )

    tstamps, parse_ts, wrangle_ts, store_ts = [], [], [] ,[]
    alertcount = 0
    with open(filename, 'r+') as f:
        text = f.read()
        match = re.findall(log_pattern, text)
        if match:
            # print("found", match.groups())
            # [print(m) for m in match]
            for m in match:
                d, t, a, pt, wt, st = m
                # print(d, t, a, pt, wt, st)
                tstamps.append((d,t))
                alertcount += int(a)
                parse_ts.append(float(pt))
                wrangle_ts.append(float(wt))
                store_ts.append(float(st))

    return parse_ts, wrangle_ts, store_ts

# parse_ts, wrangle_ts, store_ts = parse_consumer_logs('brokerpoll_counts_LASS.log')
# plt.plot(parse_ts, label='parse time')
# plt.plot(wrangle_ts, label='wrangle time')
# plt.plot(store_ts, label='store time')
# plt.xlabel("alert block (10 alerts each)")
# plt.ylabel("Time (s)")
# plt.legend()
# # plt.savefig('timseries.pdf')
# plt.show()

def milliontest(
    laptoplog='logs/brokerpoll_counts_LASS-may13.log',
    brokerpollog='logs/brokerpoll_counts_LASS-aug25.log',
    sourceimporterlog='logs/source-importer-aug25.part2.log'
):
    # Laptop log
    parse_ts, wrangle_ts, store_ts = parse_consumer_logs(laptoplog)
    laptop_means = [ # for alerts in batches of 10
        np.mean(parse_ts),
        np.mean(wrangle_ts),
        np.mean(store_ts)
    ]

    parse_ts, wrangle_ts, store_ts = parse_consumer_logs(brokerpollog)
    # parse_ts, wrangle_ts, store_ts = parse_consumer_logs('logs/brokerpoll_counts_LASS-aug5.log')
    # parse_ts, wrangle_ts, store_ts = parse_consumer_logs('logs/prelimtests_brokerpoll_counts_LASS-jul31.log')
    # parse_ts, wrangle_ts, store_ts = parse_consumer_logs('logs/million_brokerpoll_counts_LASS-aug4.log')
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
    # some missing alerts... add a fudge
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
            # label='store time',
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
    # axs['D'].hist(parse_ts, bins=150)
    axs['D'].set_xlim(0, 1)
    axs['D'].legend()
    axs['D'].set_xlabel("Times (s)")
    axs['D'].set_yscale('log')
    axs['D'].set_title("Time Distribution")

    plt.show()
    plt.close()


def hundredktest():
    parse_ts, wrangle_ts, store_ts = parse_consumer_logs('logs/brokerpoll_counts_LASS-may13.log')
    laptop_means = [ # for alerts in batches of 10
        np.mean(parse_ts),
        np.mean(wrangle_ts),
        np.mean(store_ts)
    ]

    parse_ts, wrangle_ts, store_ts = parse_consumer_logs('logs/brokerpoll_counts_LASS-aug10.log')
    # parse_ts, wrangle_ts, store_ts = parse_consumer_logs('logs/prelimtests_brokerpoll_counts_LASS-jul31.log')
    # parse_ts, wrangle_ts, store_ts = parse_consumer_logs('logs/million_brokerpoll_counts_LASS-aug4.log')
    vm_means = [ # for alerts in batches of 10
        np.mean(parse_ts),
        np.mean(wrangle_ts),
        np.mean(store_ts)
    ]

    time_to_import = parse_sourceimporter_logs('logs/sourceimporter-aug10.log') # seconds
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
            # label='store time',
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
    # axs['D'].hist(parse_ts, bins=150)
    axs['D'].set_xlim(0, 1)
    axs['D'].legend()
    axs['D'].set_xlabel("Times (s)")
    axs['D'].set_yscale('log')
    axs['D'].set_title("Time Distribution")

    plt.show()
    plt.close()

if __name__ == "__main__":
    # hundredktest()
    milliontest()
    # parse_sourceimporter_logs('logs/testsimporter.log')
    # parse_sourceimporter_logs('logs/source-importer-aug25.part2.log')
