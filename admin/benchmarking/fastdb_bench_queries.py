"""Measure processing-version-aware FASTDB API requests from the shell pod."""

import json
import sys
import time
from urllib.parse import quote

from fastdb.fastdb_client import FASTDBClient


def measure(client, endpoint, criteria):
    """Time the request through response decoding."""
    started = time.perf_counter()
    result = client.post(endpoint, json=criteria, verifyloggedin=False)
    return result, time.perf_counter() - started


def benchmark_queries(client, processing_version, broker):
    """Run the count, cone, and topic requests for a single processing version."""
    version = quote(processing_version, safe="")
    counts = {}
    for name, endpoint_name in (("root_diaobject", "rootdiaobject"),
                                ("diasource", "diasource"), ("diaforcedsource", "diaforcedsource")):
        counts[name] = client.post(f"count/{endpoint_name}/{version}", json={})["count"]

    info = client.post(f"ltcv/getmanyltcvs/{version}", json={"limit": 1, "return_object_info": True})["objinfo"]
    if not info["ra"] or info["ra"][0] is None or info["dec"][0] is None:
        raise RuntimeError("No object with coordinates was returned for the cone search.")
    center = {"ra": info["ra"][0], "dec": info["dec"][0]}

    cone, cone_time = measure(client, f"objectsearch/{version}", {**center, "radius": 60})
    topic = "lass-topic"
    # Override the endpoint's seven-day default to include historical synthetic detections.
    alerts, topic_time = measure(client, f"ltcv/sourcesfrombroker/{quote(broker, safe='')}/{topic}/{version}",
                                 {"detected_since_mjd": -1e9, "mjd_now": 1e9})
    sources = sum(len(root["diasources"]["diasourceid"]) for root in alerts.values())
    return {"status": "completed", "processing_version": processing_version, "table_rows": counts,
            "cone": {**center, "seconds": cone_time, "rows": len(set(cone["rootid"])), "radius_arcmin": 1},
            "topic": {"seconds": topic_time, "rows": sources, "name": topic}}


if __name__ == "__main__":
    credentials = json.load(sys.stdin)
    client = FASTDBClient("http://webap:8080/", **credentials, retries=0, info=False)
    if sys.argv[1:] != ["--check-login"]:
        print(json.dumps(benchmark_queries(client, *sys.argv[1:])))
