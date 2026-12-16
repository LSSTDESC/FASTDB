"""Publish LASS alerts and record Kafka acknowledgements in the LASS environment."""

import argparse
from functools import partial
from importlib.metadata import version
import json
from pathlib import Path
import subprocess
import sys

from lass.lassproducer import Producer, _alert_serializer, generate, startbroker


def ensure_broker():
    """Use the existing LASS broker if present, including a stopped container."""
    names = subprocess.check_output(
        ["docker", "ps", "-a", "--filter", "name=^/lassbroker$", "--format", "{{.Names}}"],
        text=True,
    ).splitlines()
    if "lassbroker" not in names:
        # The LASS startup script's final topic-creation command may require a TTY.
        # Delivery callbacks determine whether Kafka actually accepted the alerts.
        startbroker()
    elif subprocess.check_output(
        ["docker", "inspect", "--format", "{{.State.Running}}", "lassbroker"], text=True
    ).strip() != "true":
        subprocess.run(["docker", "start", "lassbroker"], check=True)


def publish(count, batch_size, manifest_path, append=False):
    """Write one JSON line per successful delivery, including during partial runs."""
    schema = (10, 0)
    serialize = _alert_serializer(avro=True, schema_ver=schema)
    acknowledged = 0
    failed = 0
    with manifest_path.open("a" if append else "x", encoding="utf-8", buffering=1) as manifest:
        def acknowledge(source_id, object_id, error, message):
            """Record the location Kafka assigned to one accepted alert."""
            nonlocal acknowledged, failed
            if error is not None:
                failed += 1
                print(f"Kafka delivery failed for source {source_id}: {error}", file=sys.stderr)
                return
            manifest.write(json.dumps({
                "run_id": manifest_path.parent.name,
                "diasourceid": source_id,
                "diaobjectid": object_id,
                "topic": message.topic(),
                "partition": message.partition(),
                "offset": message.offset(),
            }) + "\n")
            acknowledged += 1

        ensure_broker()
        producer = Producer({"bootstrap.servers": "localhost:19092"})
        for start in range(0, count, batch_size):
            alerts, _ = generate(numalerts=min(batch_size, count - start), schema_ver=schema)
            try:
                for alert in alerts:
                    payload = serialize(alert)
                    callback = partial(acknowledge, alert["diaSourceId"], alert["diaSource"]["diaObjectId"])
                    while True:
                        try:
                            producer.produce("lass-topic", payload, callback=callback)
                            break
                        except BufferError:
                            # Let Kafka drain the producer queue before retrying this alert.
                            producer.poll(0.1)
                    producer.poll(0)
            finally:
                producer.flush()
            print(f"Kafka acknowledged {acknowledged} of {count} alerts.", flush=True)
            del alerts
    if failed or acknowledged != count:
        raise RuntimeError(f"Kafka acknowledged {acknowledged} of {count} alerts ({failed} delivery failures).")


def main():
    """Read the arguments passed by fastdb-bench and start the publisher."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", action="version", version=version("lass"))
    parser.add_argument("count", type=int)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("-b", "--batch-size", type=int)
    parser.add_argument("--append", action="store_true")
    args = parser.parse_args()
    publish(args.count, args.batch_size or args.count, args.manifest, append=args.append)


if __name__ == "__main__":
    main()
