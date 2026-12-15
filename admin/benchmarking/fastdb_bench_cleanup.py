"""Delete a completed benchmark's exact records from the FASTDB shell pod."""

import datetime as dt
import json
import os
import sys

import db


def require(condition, message):
    """Stop cleanup when the target or record ownership cannot be confirmed."""
    if not condition:
        raise RuntimeError(message)


def batches(ids, field, **scope):
    """Build bounded MongoDB queries for an exact list of IDs."""
    for start in range(0, len(ids), 5000):
        yield {field: {"$in": ids[start:start + 5000]}, **scope}


def timestamp(value):
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))


def clean(manifest, run_id, count, collection, processing_version, broker, started, drained):
    """Validate the full run before deleting its records from either database."""
    require(db.dbhost == "postgres" and os.environ.get("MONGODB_HOST") == "mongodb",
            "Cleanup requires namespace-local databases.")
    rows = [json.loads(line) for line in manifest]
    pairs = {row["diasourceid"]: row["diaobjectid"] for row in rows}
    sources = list(pairs)
    objects = list(set(pairs.values()))
    offsets = {(row["partition"], row["offset"]) for row in rows}
    require(len(rows) == len(sources) == len(objects) == len(offsets) == count and
            all(row["topic"] == "lass-topic" and row["run_id"] == run_id for row in rows),
            "Manifest must contain distinct source, object and Kafka coordinates for this run.")

    with db.MGCon() as mongo, db.DBCon() as pg:
        pg.execute_nofetch("SET LOCAL lock_timeout = '10s'")
        pg.execute_nofetch("SET LOCAL statement_timeout = '120s'")
        # Keep PostgreSQL references stable between the checks and the deletes.
        pg.execute_nofetch("""LOCK TABLE base_procver_of_procver, base_processing_version, processing_version,
            diaobject, diaobject_position, diaobject_host_match, diaforcedsource,
            diasource, diasource_extra, diasource_brokerinfo IN SHARE ROW EXCLUSIVE MODE""")
        version_rows, _ = pg.execute("""
            SELECT b._table, b.id, (SELECT count(*) FROM base_procver_of_procver other
                                    WHERE other.base_procver_id=b.id)
              FROM base_processing_version b
              JOIN base_procver_of_procver j ON j.base_procver_id=b.id
              JOIN processing_version v ON v.id=j.procver_id
             WHERE v.description=%(name)s AND b._table IN ('diasource','diaobject','diaobject_position')
        """, {"name": processing_version})
        require(len(version_rows) == 3 and len({table for table, _, _ in version_rows}) == 3 and
                all(uses == 1 for _, _, uses in version_rows),
                "Cleanup requires three dedicated LASS base processing versions.")
        versions = {table: version for table, version, _ in version_rows}

        broker_docs = []
        broker_collection = mongo.collection(f"{collection}_brokerinfo")
        for query in batches(sources, "diasourceid"):
            broker_docs.extend(broker_collection.find(query, {
                "diasourceid": 1, "diaobjectid": 1, "brokername": 1, "topic": 1, "msgtime": 1,
                "savetime": 1, "prv_diasourceid": 1, "prv_diaforcedsourceid": 1,
            }))
        begin, end = timestamp(started), timestamp(drained)
        require(len(broker_docs) == count and {doc["diasourceid"] for doc in broker_docs} == set(pairs) and
                all(doc["diaobjectid"] == pairs[doc["diasourceid"]] and doc["brokername"] == broker
                    and doc["topic"] == "lass-topic" and doc.get("msgtime") is not None
                    and begin <= doc["msgtime"].replace(tzinfo=dt.timezone.utc) <= end
                    and not (doc.get("prv_diasourceid") or doc.get("prv_diaforcedsourceid"))
                    for doc in broker_docs),
                "MongoDB broker records do not uniquely match the manifest and publish window.")
        # The import checkpoint must be past these records so a later job skips them.
        watermark, _ = pg.execute("SELECT t FROM diasource_import_time WHERE collection=%(collection)s",
                                  {"collection": collection})
        require(watermark and watermark[0][0].replace(tzinfo=dt.timezone.utc) >=
                max(doc["savetime"].replace(tzinfo=dt.timezone.utc) for doc in broker_docs),
                "The importer has not advanced past all benchmark records.")

        mongo_targets = [
            (f"{collection}_diasource", "diasourceid", sources, {}),
            (f"{collection}_diasource_extra", "diasourceid", sources, {}),
            (f"{collection}_thumbnails", "diasourceid", sources, {}),
            (f"{collection}_diaobject", "diaobjectid", objects, {}),
            ("source_thumbnails", "diasourceid", sources, {"base_procver_id": str(versions["diasource"])}),
            (f"{collection}_brokerinfo", "_id", [doc["_id"] for doc in broker_docs], {}),
        ]
        for name, field, ids, scope in mongo_targets:
            matched = sum(mongo.collection(name).count_documents(query)
                          for query in batches(ids, field, **scope))
            require(matched == count, f"Expected {count} matching MongoDB records in {name}; found {matched}.")

        params = {"objects": objects, "sources": sources, "version": versions["diasource"], "broker": broker,
                  "position_version": versions["diaobject_position"]}
        references, _ = pg.execute("""
            SELECT EXISTS (SELECT 1 FROM diasource WHERE diaobjectid=ANY(%(objects)s)
                           AND NOT (diasourceid=ANY(%(sources)s) AND base_procver_id=%(version)s))
                OR EXISTS (SELECT 1 FROM diaforcedsource WHERE diaobjectid=ANY(%(objects)s))
                OR EXISTS (SELECT 1 FROM diaobject_host_match WHERE diaobjectid=ANY(%(objects)s))
                OR EXISTS (SELECT 1 FROM diaobject_position WHERE diaobjectid=ANY(%(objects)s)
                           AND base_procver_id IS DISTINCT FROM %(position_version)s)
                OR EXISTS (SELECT 1 FROM diasource_brokerinfo WHERE diasourceid=ANY(%(sources)s)
                           AND (brokername IS DISTINCT FROM %(broker)s OR topic IS DISTINCT FROM 'lass-topic'
                                OR base_procver_id IS DISTINCT FROM %(version)s))
        """, params)
        require(not references[0][0], "A record outside the benchmark scope references a candidate.")
        pg_pairs, _ = pg.execute("""SELECT diasourceid, diaobjectid FROM diasource
            WHERE diasourceid=ANY(%(sources)s) AND base_procver_id=%(version)s""", params)
        require(dict(pg_pairs) == pairs, "PostgreSQL source and object IDs do not match the manifest.")

        # Delete dependent rows first. Shared root objects are outside this list.
        for table, field, ids, version in (
            ("diasource_brokerinfo", "diasourceid", sources, "diasource"),
            ("diasource_extra", "diasourceid", sources, "diasource"),
            ("diasource", "diasourceid", sources, "diasource"),
            ("diaobject_position", "diaobjectid", objects, "diaobject_position"),
            ("diaobject", "diaobjectid", objects, "diaobject"),
        ):
            pg.execute_nofetch(f"DELETE FROM {table} WHERE {field}=ANY(%(ids)s) AND base_procver_id=%(version)s",
                              {"ids": ids, "version": versions[version]})
            require(pg.cursor.rowcount == count, f"Unexpected PostgreSQL deletion count for {table}.")
        pg.commit()
        print(f"PostgreSQL committed deletion of {count} benchmark alerts and their scoped rows.", flush=True)

        # MongoDB is a separate write step. Log committed work for recovery.
        for name, field, ids, scope in mongo_targets:
            target = mongo.collection(name)
            removed = sum(target.delete_many(query).deleted_count for query in batches(ids, field, **scope))
            print(f"MongoDB {name}: deleted {removed} documents.", flush=True)
            require(removed == count and
                    not any(target.count_documents(query) for query in batches(ids, field, **scope)),
                    f"MongoDB cleanup incomplete for {name}. See cleanup.log for committed deletions.")


if __name__ == "__main__":
    run, size, prefix, version, broker_name, start, drain = sys.argv[1:]
    clean(sys.stdin, run, int(size), prefix, version, broker_name, start, drain)
