"""Run LASS and collect the logs used to measure FASTDB ingestion."""

import configparser
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from uuid import UUID

import yaml


class BenchmarkError(Exception):
    """A failed preflight check or a run that could not verify ingestion."""


def require(condition, message):
    """Stop the run with a message the operator can act on."""
    if not condition:
        raise BenchmarkError(message)


def utc_now():
    return dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")


def completed_messages(log):
    """Count only batches that reached the log entry after the MongoDB store."""
    pending = total = 0
    for line in log.splitlines():
        batch = re.search(r" - Handling (\d+) messages;", line)
        if batch:
            pending = int(batch[1])
        elif " - ...added to mongodb:" in line:
            total += pending
            pending = 0
    return total


class Benchmark:
    """Manage one LASS run, its Kubernetes observations, and its artifacts."""

    def __init__(self, args, directory):
        self.args = args
        self.directory = directory
        self.start = time.monotonic()
        self.importer_states = {}
        self.kubectl = ["kubectl", "--context", args.context, "--namespace", args.namespace]
        self.summary = {
            "status": "failed",
            "started_at": utc_now(),
            "context": args.context,
            "namespace": args.namespace,
            "alerts_requested": args.alerts,
            "timeout_seconds": args.timeout,
            "report_status": "not generated",
        }

    def remaining(self):
        """Return the time left in the run's shared timeout budget."""
        seconds = self.args.timeout - (time.monotonic() - self.start)
        require(seconds > 0, "Benchmark timed out waiting for ingestion.")
        return seconds

    def command(self, *args, check=True, timeout=None):
        """Capture command output within the remaining run budget."""
        return subprocess.run(args, check=check, capture_output=True, text=True,
                              errors="replace", timeout=min(30, self.remaining()) if timeout is None else timeout)

    def kube(self, *args, check=True, timeout=None):
        """Run kubectl against the context and namespace chosen for this run."""
        return self.command(*self.kubectl, *args, check=check, timeout=timeout).stdout

    def resource(self, *args, timeout=None):
        """Read a Kubernetes resource as a Python object."""
        return json.loads(self.kube("get", *args, "-o", "json", timeout=timeout))

    def preflight(self):
        """Check the namespace opt-in, ingestion configuration, and LASS prerequisites."""
        for checkout in {Path.cwd(), Path(__file__).resolve().parent}:
            branch = self.command("git", "-C", str(checkout), "branch", "--show-current", check=False)
            require(branch.stdout.strip() != "candiapl-main", "Benchmarks are blocked on candiapl-main.")

        namespace = self.resource("namespace", self.args.namespace)["metadata"]
        labels = namespace.get("labels", {})
        require(not re.search(r"(^|[-_])(prod|production)([-_]|$)", self.args.namespace, re.I),
                "Benchmarks are blocked in production namespaces.")
        require(labels.get("fastdb-benchmark") == "enabled",
                "The target namespace must have the fastdb-benchmark=enabled label.")
        if self.args.cleanup:
            require(labels.get("fastdb-benchmark-cleanup") == "enabled",
                    "Cleanup requires the fastdb-benchmark-cleanup=enabled namespace label.")
            self.cleanup_namespace_uid = namespace["uid"]
            self.summary["cleanup_status"] = "pending"

        config_map = self.resource("configmap", "ingestion-config")
        config = yaml.safe_load(config_map["data"]["brokerconsumer.yaml"])
        require(isinstance(config, dict), "The brokerconsumer configuration is empty or invalid.")
        broker = config.get("brokers", {}).get("lass", {})
        require(broker.get("server") in {"localhost:19092", "host.docker.internal:19092"}
                and broker.get("topics") == ["lass-topic"]
                and broker.get("schemaless") is True and broker.get("schema_in_key", False) is False
                and Path(broker.get("schemafile", "")).name == "lsst.v10_0.alert.avsc",
                "The target must consume LASS v10.0 schemaless Avro from the VM's lass-topic.")
        collection = broker.get("mongodb_collection_base")
        log_name = broker.get("loggername_prefix", "") + broker.get("loggername", "")
        require(collection and re.fullmatch(r"[\w.-]+", log_name), "Invalid LASS logging or collection config.")
        self.count_path = f"/logs/brokerpoll_counts_{log_name}.log"

        importer = self.resource("cronjob", "source-importer")
        spec = importer["spec"]
        require(not spec.get("suspend"), "The source-importer CronJob is suspended.")
        containers = spec["jobTemplate"]["spec"]["template"]["spec"]["containers"]
        container = next(c for c in containers if c["name"] == "source-importer")
        command = container.get("command", []) + container.get("args", [])
        if command and command[0].endswith("/bash"):
            # Helm embeds the importer invocation in a multiline shell script.
            lines = command[-1].replace("\\\n", " ").splitlines()
            command = next((shlex.split(line) for line in lines if "/source_importer.py " in line), [])
        require("-c" in command and "-o" in command,
                "The source-importer command must specify collections and processing versions.")
        collections = command[command.index("-c") + 1:command.index("-o")]
        require(collection in collections,
                "The source-importer CronJob must import the LASS collection.")
        self.query_processing_version = command[command.index("-s") + 1] if "-s" in command else None
        self.query_broker = broker.get("brokername_for_alerts")
        if self.args.controlled_imports:
            require(collections == [collection] and "-s" in command and "-o" in command and
                    command.index("-s") + 1 < len(command) and command.index("-o") + 1 < len(command) and
                    any(flag in command for flag in ("-v", "--verbose")) and
                    not any(arg in {"-b", "--batchmins", "--t1", "-d", "--debug-just-read-mongo"}
                            or arg.startswith(("--batchmins=", "--t1=")) for arg in command),
                    "Controlled imports require a verbose LASS-only importer with its normal, unsplit import window.")
            self.controlled_source_version = command[command.index("-s") + 1]
            self.controlled_object_version = command[command.index("-o") + 1]
            for permission in (("patch", "cronjobs.batch/source-importer"), ("create", "jobs.batch"),
                               ("delete", "jobs.batch"), ("create", "pods", "--subresource=exec")):
                self.kube("auth", "can-i", *permission)
        if self.args.cleanup:
            versions = {command[command.index(flag) + 1] for flag in ("-o", "-p", "-s", "-f") if flag in command}
            require(set(config["brokers"]) == {"lass"} and not broker.get("cache_alerts") and
                    collections == [collection] and
                    len(versions) == 1 and all(flag in command for flag in ("-o", "-p", "-s", "-f")),
                    "Cleanup requires a LASS-only importer and broker, one processing version, and no alert cache.")
            self.cleanup_collection = collection
            self.cleanup_version = versions.pop()
            self.cleanup_config_version = config_map["metadata"]["resourceVersion"]
            self.cleanup_importer_spec = spec
            self.cleanup_broker = broker.get("brokername_for_alerts")
            require(self.cleanup_broker and not broker.get("no_wrangle"),
                    "Cleanup requires an explicit LASS broker name and normal ingestion.")

        mongo_host = self.kube("get", "configmap", "mongodb-config", "-o", "jsonpath={.data.MONGODB_HOST}")
        require(mongo_host == "mongodb", "The benchmark requires the namespace-local MongoDB service.")
        for name in ("mongodb", "postgres"):
            service = self.resource("service", name)["spec"]
            require(service.get("selector") and service.get("type") != "ExternalName",
                    f"The benchmark requires a namespace-local {name} service.")

        deployment = self.resource("deployment", "brokerconsumer")
        require(deployment.get("status", {}).get("readyReplicas") == 1
                and deployment["spec"].get("replicas", 1) == 1,
                "The benchmark needs exactly one ready brokerconsumer replica.")
        pods = self.resource("pods", "-l", "app=brokerconsumer")["items"]
        pods = [pod for pod in pods if not pod["metadata"].get("deletionTimestamp")]
        require(len(pods) == 1, "The brokerconsumer pods must be stable before starting.")
        self.consumer = pods[0]["metadata"]["name"]

        self.command("docker", "info", "--format", "{{.ServerVersion}}")
        if self.args.trim_kafka:
            require(set(config["brokers"]) == {"lass"}, "--trim-kafka requires a LASS-only broker.")
            consumer = next(c for c in pods[0]["spec"]["containers"] if c["name"] == "brokerconsumer")
            consumer_args = consumer.get("command", []) + consumer.get("args", [])
            require(consumer_args == ["/venv/bin/python", "/fastdb/services/brokerconsumer.py",
                                     "/config/brokerconsumer.yaml"],
                    "--trim-kafka requires the standard single-node brokerconsumer command.")
            group = broker.get("groupid", "").replace("{barf}", "abcdef").replace("{barf2}", "abcdef")
            require(re.fullmatch(r"[\w.-]+", group), "Invalid LASS Kafka consumer group.")
            self.kafka_group = group
            self.kafka_trim_offset = self.kafka_end_offset()
            require(self.kafka_committed_offset() == self.kafka_trim_offset,
                    "--trim-kafka requires the active FASTDB consumer to be caught up before the run.")
            self.command("docker", "exec", "lassbroker", "test", "-x",
                         "/opt/kafka/bin/kafka-delete-records.sh")
        lass = shutil.which("lass")
        require(lass, "The LASS executable must be on PATH.")
        # Use LASS's environment even when fastdb-bench itself is installed via pipx.
        lass_python = Path(lass).resolve().with_name("python")
        require(lass_python.is_file(), "Could not find Python alongside the LASS executable.")
        publisher = Path(__file__).resolve().with_name("fastdb_bench_publish.py")
        self.lass_command = [str(lass_python), str(publisher)]
        self.summary.update(
            lass_version=self.command(*self.lass_command, "--version").stdout.strip(),
            brokerconsumer_pod=self.consumer,
            brokerconsumer_image=next(c["image"] for c in pods[0]["spec"]["containers"]
                                      if c["name"] == "brokerconsumer"),
            importer_image=container["image"],
            importer_schedule=spec["schedule"],
            lass_collection=collection,
        )

    def importer_jobs(self):
        """Find Jobs owned by the source-importer CronJob."""
        return {job["metadata"]["name"]: job for job in self.resource("jobs")["items"]
                if any(owner["kind"] == "CronJob" and owner["name"] == "source-importer"
                       for owner in job["metadata"].get("ownerReferences", []))}

    def report_importer(self, name, status):
        """Print each observed job state once, with elapsed time on success."""
        if not self.args.verbose:
            return
        if any(c["type"] == "Failed" and c["status"] == "True"
               for c in status.get("conditions", [])):
            state = "failed"
        elif status.get("completionTime"):
            state = "completed"
        elif status.get("startTime"):
            state = "started"
        else:
            state = "pending"
        if self.importer_states.get(name) == state:
            return
        self.importer_states[name] = state
        if state == "completed" and status.get("startTime"):
            start = dt.datetime.fromisoformat(status["startTime"].replace("Z", "+00:00"))
            end = dt.datetime.fromisoformat(status["completionTime"].replace("Z", "+00:00"))
            state += f" in {(end - start).total_seconds():g} s (Kubernetes job time)"
        print(f"Source importer job {name}: {state}", flush=True)

    def save_importer_logs(self, jobs, saved):
        """Refresh active pod logs and retain the latest previous container logs."""
        pods = self.resource("pods")["items"]
        for pod in pods:
            name = pod["metadata"]["name"]
            job = next((owner["name"] for owner in pod["metadata"].get("ownerReferences", [])
                        if owner["kind"] == "Job"), None)
            if job not in jobs or name in saved:
                continue
            result = self.command(*self.kubectl, "logs", name, "-c", "source-importer",
                                  "--timestamps", check=False)
            if result.returncode == 0:
                (self.directory / "source-importer" / f"{name}.log").write_text(result.stdout, encoding="utf-8")
                if pod["status"]["phase"] in {"Succeeded", "Failed"}:
                    saved.add(name)
                    if pod["status"]["phase"] == "Succeeded":
                        self.completed_job_logs.add(job)

            if any(c.get("restartCount") for c in pod["status"].get("containerStatuses", [])
                   if c["name"] == "source-importer"):
                previous = self.kube("logs", name, "-c", "source-importer", "--previous", "--timestamps",
                                     check=False)
                if previous:
                    (self.directory / "source-importer" / f"{name}.previous.log").write_text(
                        previous, encoding="utf-8")

    def count_log_stat(self):
        """Read the broker count log's inode and size, or zeros before it exists."""
        return self.kube("exec", self.consumer, "-c", "brokerconsumer", "--", "sh", "-c",
                         'if [ -f "$1" ]; then stat -c "%i %s" "$1"; else echo "0 0"; fi',
                         "sh", self.count_path).split()

    def capture_consumer(self, baseline_inode, offset):
        """Save broker logs for this run and count messages stored in MongoDB."""
        inode, size = map(int, self.count_log_stat())
        require(not baseline_inode or (inode == baseline_inode and size >= offset),
                "The brokerconsumer count log changed during the run.")
        log = ""
        if inode:
            log = self.kube("exec", self.consumer, "-c", "brokerconsumer", "--", "tail",
                            "-c", f"+{offset + 1}", self.count_path)
        (self.directory / "brokerconsumer-counts.log").write_text(log, encoding="utf-8")
        stdout = self.kube("logs", self.consumer, "-c", "brokerconsumer", "--timestamps",
                           f"--since-time={self.summary['producer_started_at']}")
        (self.directory / "brokerconsumer.log").write_text(stdout, encoding="utf-8")
        return completed_messages(log)

    def ingest(self, lass):
        """Publish alerts and wait for the scheduled importer while saving logs."""
        (self.directory / "source-importer").mkdir()
        # Exclude previously finished jobs, but keep jobs already in progress.
        baseline_jobs = {name for name, job in self.importer_jobs().items()
                         if job.get("status", {}).get("completionTime") or
                         any(c["type"] == "Failed" and c["status"] == "True"
                             for c in job.get("status", {}).get("conditions", []))}
        # Count only log entries appended after the benchmark starts.
        inode, offset = map(int, self.count_log_stat())
        saved = set()
        self.completed_job_logs = set()
        jobs_at_drain = None
        producer_start = time.monotonic()
        self.summary["producer_started_at"] = utc_now()

        with (self.directory / "lass.log").open("w", encoding="utf-8") as output:
            with subprocess.Popen(lass, stdout=output, stderr=subprocess.STDOUT, start_new_session=True) as producer:
                try:
                    while True:
                        exit_code = producer.poll()
                        if exit_code is not None and "producer_seconds" not in self.summary:
                            self.summary["producer_seconds"] = round(time.monotonic() - producer_start, 3)
                            self.summary["producer_exit_code"] = exit_code
                        count = self.capture_consumer(inode, offset)
                        jobs = self.importer_jobs()
                        for name in jobs.keys() - baseline_jobs:
                            self.report_importer(name, jobs[name].get("status", {}))
                        self.save_importer_logs(jobs.keys() - baseline_jobs, saved)
                        self.summary["consumer_messages_stored"] = count
                        require(exit_code in (None, 0), f"LASS exited with status {exit_code}. See lass.log.")
                        require(count <= self.args.alerts, "Unexpected extra LASS traffic during the run.")
                        if exit_code == 0 and count == self.args.alerts:
                            if jobs_at_drain is None:
                                # A later Job starts with the final LASS batch already in MongoDB.
                                self.summary["consumer_drained_at"] = utc_now()
                                jobs_at_drain = set(jobs)
                            for name in jobs.keys() - jobs_at_drain:
                                if name in self.completed_job_logs and jobs[name]["status"].get("completionTime"):
                                    status = jobs[name]["status"]
                                    self.summary.update(
                                        importer_job=name,
                                        importer_job_started_at=status.get("startTime"),
                                        importer_job_completed_at=status["completionTime"],
                                    )
                                    return
                        time.sleep(min(5, self.remaining()))
                finally:
                    if producer.poll() is None:
                        try:
                            os.killpg(producer.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass

    def kafka_end_offset(self):
        """Read the log end and require the standard single-partition LASS topic."""
        output = self.command("docker", "exec", "lassbroker", "/opt/kafka/bin/kafka-get-offsets.sh",
                              "--bootstrap-server", "localhost:9092", "--topic", "lass-topic").stdout
        match = re.fullmatch(r"lass-topic:0:(\d+)", output.strip())
        require(match, "--trim-kafka requires lass-topic to have exactly one partition (0).")
        return int(match[1])

    def kafka_committed_offset(self):
        """Read the active FASTDB group's committed offset for the LASS partition."""
        output = self.command("docker", "exec", "lassbroker", "/opt/kafka/bin/kafka-consumer-groups.sh",
                              "--bootstrap-server", "localhost:9092", "--describe",
                              "--group", self.kafka_group).stdout
        rows = [line.split() for line in output.splitlines()]
        rows = [row for row in rows if row[:3] == [self.kafka_group, "lass-topic", "0"]]
        require(len(rows) == 1 and len(rows[0]) >= 9 and rows[0][3].isdigit() and rows[0][6] != "-",
                "Could not verify the active FASTDB consumer and its committed LASS offset.")
        return int(rows[0][3])

    def trim_verified_batch(self, batch):
        """Delete the Kafka prefix only after the verified batch has been committed."""
        start = self.kafka_trim_offset
        end = start + len(batch)
        require(all(entry["topic"] == "lass-topic" and entry["partition"] == 0 for entry in batch)
                and sorted(entry["offset"] for entry in batch) == list(range(start, end))
                and self.kafka_end_offset() == end,
                "Kafka offsets do not match the verified batch. No trim requested for this batch.")
        deadline = time.monotonic() + 60
        while True:
            committed = self.kafka_committed_offset()
            if committed == end:
                break
            require(committed < end and time.monotonic() < deadline,
                    "FASTDB did not commit the verified batch boundary. No trim requested for this batch.")
            time.sleep(min(2, self.remaining()))

        request = {"partitions": [{"topic": "lass-topic", "partition": 0, "offset": end}], "version": 1}
        # The Kafka CLI needs a file inside the broker container.
        result = subprocess.run(
            ["docker", "exec", "-i", "lassbroker", "sh", "-ec",
             'file=$(mktemp); trap \'rm -f "$file"\' EXIT; cat > "$file"; '
             '/opt/kafka/bin/kafka-delete-records.sh --bootstrap-server localhost:9092 --offset-json-file "$file"'],
            input=json.dumps(request), check=True, capture_output=True, text=True,
            timeout=min(30, self.remaining()),
        )
        require(re.search(rf"^partition: lass-topic-0\s+low_watermark: {end}\s*$",
                          result.stdout, re.MULTILINE),
                f"Kafka did not confirm trimming before offset {end}: {result.stdout.strip()}")
        self.kafka_trim_offset = end
        if self.args.verbose:
            print(f"Kafka: trimmed lass-topic partition 0 before offset {end}.", flush=True)
        return end

    def ingest_controlled(self, manifest):
        """Pause the CronJob, then publish and import one batch at a time."""
        (self.directory / "source-importer").mkdir()
        cron = self.resource("cronjob", "source-importer")
        require(not cron["spec"].get("suspend"), "The source-importer CronJob is already paused.")
        uid = cron["metadata"]["uid"]
        annotation = "fastdb-benchmark-run"
        annotations = cron["metadata"].get("annotations", {})
        require(annotation not in annotations, "Another controlled run holds the importer schedule.")
        suspend = [
            {"op": "test", "path": "/metadata/resourceVersion", "value": cron["metadata"]["resourceVersion"]},
            {"op": "add", "path": "/spec/suspend", "value": True},
        ]
        if "annotations" not in cron["metadata"]:
            suspend.append({"op": "add", "path": "/metadata/annotations", "value": {}})
        suspend.append({"op": "add", "path": f"/metadata/annotations/{annotation}", "value": self.directory.name})
        restore = [
            {"op": "test", "path": "/metadata/uid", "value": uid},
            {"op": "test", "path": f"/metadata/annotations/{annotation}", "value": self.directory.name},
            {"op": "test", "path": "/spec/suspend", "value": True},
            {"op": "remove", "path": f"/metadata/annotations/{annotation}"},
        ]
        if "suspend" in cron["spec"]:
            restore.append({"op": "replace", "path": "/spec/suspend", "value": cron["spec"]["suspend"]})
        else:
            restore.append({"op": "remove", "path": "/spec/suspend"})

        active_job = None
        try:
            self.kube("patch", "cronjob", "source-importer", "--type=json", "-p", json.dumps(suspend))
            # Suspending prevents new scheduled jobs. Let existing ones finish.
            while any(not any(c["type"] in {"Complete", "Failed"} and c["status"] == "True"
                              for c in job.get("status", {}).get("conditions", []))
                      for job in self.importer_jobs().values()):
                time.sleep(min(2, self.remaining()))

            baseline_roots = {str(UUID(root_id)) for root_id, in self.read_root_snapshot()}
            inode, offset = map(int, self.count_log_stat())
            saved = set()
            self.completed_job_logs = set()
            self.summary.update(producer_seconds=0, controlled_imports=[], producer_commands=[],
                                producer_started_at=utc_now())
            manifest.touch(exist_ok=False)
            with (self.directory / "lass.log").open("w", encoding="utf-8") as output, \
                 manifest.open("rb") as entries:
                for index, start in enumerate(range(0, self.args.alerts, self.args.batch_size), 1):
                    size = min(self.args.batch_size, self.args.alerts - start)
                    command = [*self.lass_command, str(size), str(manifest), "--append"]
                    self.summary["producer_commands"].append(command)
                    started = time.monotonic()
                    result = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT,
                                            timeout=self.remaining())
                    self.summary["producer_seconds"] += round(time.monotonic() - started, 3)
                    self.summary["producer_exit_code"] = result.returncode
                    require(result.returncode == 0, "LASS publishing failed. See lass.log.")
                    batch = [json.loads(line) for line in entries]
                    ids = [entry["diasourceid"] for entry in batch]
                    require(len(ids) == len(set(ids)) == size, "Batch manifest does not match the published count.")
                    while True:
                        count = self.capture_consumer(inode, offset)
                        self.summary["consumer_messages_stored"] = count
                        require(count <= start + size, "Unexpected extra LASS traffic during the run.")
                        if count == start + size:
                            self.summary["consumer_drained_at"] = utc_now()
                            break
                        time.sleep(min(2, self.remaining()))

                    # Temporary directory names may contain underscores, which Job names forbid.
                    job_run_name = self.directory.name.replace("_", "-")
                    active_job = f"source-importer-{job_run_name}-{index}"
                    self.kube("create", "job", active_job, "--from=cronjob/source-importer")
                    if self.args.verbose:
                        print(f"Source importer job {active_job}: submitted for {size:,} alerts", flush=True)
                    status = self.wait_for_controlled_job(active_job, saved)
                    job = active_job
                    active_job = None
                    self.verify_controlled_batch(job, ids)
                    batch_summary = {"job": job, "sources": size}
                    self.summary["controlled_imports"].append(batch_summary)
                    if self.args.trim_kafka:
                        batch_summary["kafka_trimmed_before_offset"] = self.trim_verified_batch(batch)
                    self.summary.update(importer_job=job, importer_job_started_at=status.get("startTime"),
                                        importer_job_completed_at=status["completionTime"])
            self.save_created_roots(manifest, baseline_roots)
        finally:
            # Use a separate command budget so expiry of --timeout cannot prevent restoration.
            recovery = [*self.kubectl, "--request-timeout=15s"]
            try:
                if active_job is not None:
                    subprocess.run([*recovery, "delete", "job", active_job, "--ignore-not-found",
                                    "--cascade=foreground", "--timeout=15s"],
                                   check=True, capture_output=True, text=True, timeout=20)
            finally:
                live = subprocess.run([*recovery, "get", "cronjob", "source-importer", "-o", "json"],
                                      check=True, capture_output=True, text=True, timeout=20)
                if json.loads(live.stdout)["metadata"].get("annotations", {}).get(annotation) == self.directory.name:
                    subprocess.run([*recovery, "patch", "cronjob", "source-importer", "--type=json", "-p",
                                    json.dumps(restore)], check=True, capture_output=True, text=True, timeout=20)
                    self.summary["importer_schedule_restored"] = True

    def wait_for_controlled_job(self, name, saved):
        """Collect the job's logs and return only after Kubernetes reports success."""
        while True:
            status = self.resource("job", name).get("status", {})
            self.report_importer(name, status)
            self.save_importer_logs({name}, saved)
            require(not any(c["type"] == "Failed" and c["status"] == "True"
                            for c in status.get("conditions", [])), f"Importer job {name} failed.")
            if name in self.completed_job_logs and status.get("completionTime"):
                return status
            time.sleep(min(2, self.remaining()))

    def verify_controlled_batch(self, job, ids):
        """Check the job's imported count and verify all its source IDs in PostgreSQL."""
        reported = []
        for path in (self.directory / "source-importer").glob(f"{job}-*.log"):
            if not path.name.endswith(".previous.log"):
                reported.extend(re.findall(r"Overall, imported .*? object positions, (\d+) sources,",
                                           path.read_text(encoding="utf-8")))
        require(reported == [str(len(ids))], f"Importer job {job} did not report exactly {len(ids)} sources.")
        # Run a read-only query through the existing FASTDB shell pod.
        query = """
import json, sys
import db, util
ids = json.load(sys.stdin)
version = util.base_procver_id(sys.argv[1], "diasource")
with db.DBCon() as conn:
    conn.execute_nofetch("SET TRANSACTION READ ONLY")
    rows, _ = conn.execute(
        "SELECT count(*) FROM diasource WHERE base_procver_id=%(version)s AND diasourceid=ANY(%(ids)s)",
        {"version": version, "ids": ids},
    )
print(rows[0][0])
"""
        result = subprocess.run(
            [*self.kubectl, "exec", "-i", "deployment/shell", "--", "/venv/bin/python", "-c", query,
             self.controlled_source_version],
            input=json.dumps(ids), capture_output=True, text=True, check=True,
            timeout=min(30, self.remaining()),
        )
        require(result.stdout.strip() == str(len(ids)), f"Importer job {job} is missing batch IDs in PostgreSQL.")

    def run(self):
        """Hold the LASS lock through preflight, publishing, and log collection."""
        # LASS uses a fixed host port and topic, so the lock is per host.
        with open(Path(tempfile.gettempdir()) / "fastdb-bench-lass.lock", "a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise BenchmarkError("Another benchmark on this host is using LASS.") from None
            self.preflight()
            credentials = self.check_query_login()
            manifest = self.directory / "alert-manifest.jsonl"
            before = self.sample_database_storage()
            try:
                if self.args.controlled_imports:
                    self.ingest_controlled(manifest)
                else:
                    lass = [*self.lass_command, str(self.args.alerts), str(manifest)]
                    if self.args.batch_size is not None:
                        lass.extend(["-b", str(self.args.batch_size)])
                    self.summary["producer_command"] = lass
                    self.ingest(lass)
            finally:
                self.save_disk_usage(before, self.sample_database_storage())
            self.summary["status"] = "completed"
            if credentials is not None:
                self.run_query_benchmark(credentials)

    def sample_database_storage(self, timeout=None):
        """Read filesystem free space at the data mount of each database container."""
        samples = {}
        for database in ("postgres", "mongodb"):
            try:
                spec = self.resource("deployment", database, timeout=timeout)["spec"]["template"]["spec"]
                container = next(c for c in spec["containers"] if c["name"] == database)
                volume_name = f"{database}-data"
                mount = next(m["mountPath"] for m in container["volumeMounts"] if m["name"] == volume_name)
                claim = next(v["persistentVolumeClaim"]["claimName"] for v in spec["volumes"]
                             if v["name"] == volume_name)
                pvc = self.resource("pvc", claim, timeout=timeout)["spec"]
                pv = pvc.get("volumeName")
                require(pv, f"Database claim {claim} is not bound to a volume.")
                output = self.kube("exec", f"deployment/{database}", "-c", database, "--",
                                   "df", "-Pk", mount, timeout=timeout)
                device, _, _, available, _, _ = output.splitlines()[-1].split(maxsplit=5)
                samples[database] = {
                    "claim": claim, "volume": pv, "storage_class": pvc.get("storageClassName"),
                    "mount": mount, "device": device, "available_bytes": int(available) * 1024,
                }
            except (BenchmarkError, OSError, subprocess.SubprocessError, KeyError,
                    StopIteration, IndexError, ValueError) as error:
                detail = getattr(error, "stderr", None) or str(error) or "Database volume or mount not found."
                samples[database] = {"error": detail.strip()}
        return samples

    def save_disk_usage(self, before, after):
        """Report the net drop in available space on each unchanged filesystem."""
        usage = {}
        for database, first in before.items():
            last = after[database]
            delta = None
            if "available_bytes" in first and "available_bytes" in last:
                if all(first[key] == last[key] for key in ("volume", "device", "mount")):
                    delta = first["available_bytes"] - last["available_bytes"]
                    print(f"{database} disk ({first['mount']}, {first['device']}): "
                          f"{first['available_bytes'] / 2**30:.2f} GiB free before, "
                          f"{last['available_bytes'] / 2**30:.2f} GiB free after, "
                          f"{delta / 2**20:+.2f} MiB used.", flush=True)
                else:
                    print(f"{database} disk: mounted filesystem changed during the run.", file=sys.stderr)
            else:
                print(f"{database} disk: {first.get('error') or last.get('error')}", file=sys.stderr)
            usage[database] = {"before": first, "after": last, "used_bytes": delta}
        usage["cleanup_enabled"] = self.args.cleanup
        self.save_disk_usage_artifact(usage)

    def sample_storage_after_cleanup(self):
        """Update the disk results after successful cleanup, even near the run deadline."""
        usage = self.summary.get("disk_usage")
        if usage is None:
            return
        for database, sample in self.sample_database_storage(timeout=10).items():
            usage[database]["after_cleanup"] = sample
            available = sample.get("available_bytes")
            if available is not None:
                print(f"{database} disk: {available / 2**30:.2f} GiB free after cleanup.", flush=True)
        self.save_disk_usage_artifact(usage)

    def save_disk_usage_artifact(self, usage):
        """Keep filesystem measurements in both the summary and the plot input."""
        self.summary["disk_usage"] = usage
        (self.directory / "disk-usage.json").write_text(json.dumps(usage, indent=2) + "\n", encoding="utf-8")

    def check_query_login(self):
        """Verify the query login before publishing and ask before skipping queries."""
        try:
            credentials = self.query_credentials()
            require(credentials is not None, "No FASTDB API credentials were found.")
            require(self.query_processing_version and self.query_broker,
                    "The query benchmark needs the importer's processing version and the LASS broker name.")
            self.run_query_worker(credentials, "--check-login", timeout=min(30, self.remaining()))
        except (BenchmarkError, OSError, subprocess.SubprocessError, ValueError, configparser.Error) as error:
            detail = self.query_error(error)
            print(f"fastdb-bench: API query preflight failed: {detail}", file=sys.stderr)
            try:
                answer = input("Continue without API queries? [y/N] ").strip().lower()
            except EOFError:
                answer = ""
            require(answer in {"y", "yes"}, "Benchmark stopped before publishing alerts.")
            self.save_query_benchmark({"status": "skipped", "error": detail})
            return None
        print("FASTDB API login succeeded.", flush=True)
        return credentials

    def run_query_worker(self, credentials, *arguments, timeout):
        """Run the API client in the shell pod and pass credentials over stdin."""
        worker = Path(__file__).with_name("fastdb_bench_queries.py").read_text(encoding="utf-8")
        return subprocess.run(
            [*self.kubectl, "exec", "-i", "deployment/shell", "--", "/venv/bin/python", "-c", worker, *arguments],
            input=json.dumps(credentials), check=True, capture_output=True, text=True, timeout=timeout,
        ).stdout

    @staticmethod
    def query_error(error):
        """Describe a query failure without including credentials."""
        if isinstance(error, subprocess.TimeoutExpired):
            return "The FASTDB API worker timed out."
        return (getattr(error, "stderr", None) or str(error)).strip()

    def run_query_benchmark(self, credentials):
        """Time FASTDB client requests on the imported data before cleanup."""
        try:
            output = self.run_query_worker(
                credentials, self.query_processing_version, self.query_broker, timeout=self.remaining(),
            )
            results = json.loads(output)
        except (BenchmarkError, OSError, subprocess.SubprocessError, ValueError) as error:
            detail = self.query_error(error)
            results = {"status": "failed", "error": detail}
            print(f"fastdb-bench: query benchmark failed: {detail}", file=sys.stderr)
        self.save_query_benchmark(results)

    def query_credentials(self):
        """Use explicit credentials first, then the saved profile for local Kind."""
        username = os.getenv("FASTDB_BENCH_USERNAME")
        password = os.getenv("FASTDB_BENCH_PASSWORD")
        if username or password:
            require(username and password, "Set both FASTDB_BENCH_USERNAME and FASTDB_BENCH_PASSWORD.")
            return {"username": username, "password": password}
        if (self.args.context, self.args.namespace) != ("kind-fastdb-local", "fastdb-local"):
            return None

        path = Path.home() / ".fastdb.ini"
        if not path.is_file():
            return None
        require(path.stat().st_mode & 0o077 == 0, "Remove group and other permissions from ~/.fastdb.ini.")
        config = configparser.ConfigParser(interpolation=None)
        with path.open(encoding="utf-8") as stream:
            config.read_file(stream)
        if not config.has_section("local-kind-cronjob"):
            return None
        profile = config["local-kind-cronjob"]
        require(profile.get("username") and profile.get("password"),
                "The local-kind-cronjob profile needs a username and password.")
        return {"username": profile["username"], "password": profile["password"]}

    def save_query_benchmark(self, results):
        """Keep query results with the run so the report can be regenerated."""
        self.summary["query_benchmark"] = results
        (self.directory / "query-benchmark.json").write_text(
            json.dumps(results, indent=2) + "\n", encoding="utf-8")

    def cleanup(self):
        """Run the scoped database cleanup only after saving the report and manifest."""
        require(self.summary["status"] == "completed", "Cleanup requires a completed ingestion run.")
        require(self.summary.get("alerts_acknowledged") == self.args.alerts,
                "Cleanup requires a complete acknowledgement manifest.")
        report = self.directory / "ingestion-timings.pdf"
        require(self.summary["report_status"] in {"generated", "partial"} and report.is_file() and
                report.stat().st_size > 0, "Cleanup requires a saved timing report.")
        namespace = self.resource("namespace", self.args.namespace)["metadata"]
        require(namespace["uid"] == self.cleanup_namespace_uid and
                namespace.get("labels", {}).get("fastdb-benchmark-cleanup") == "enabled",
                "Cleanup target changed after preflight.")
        require(self.resource("configmap", "ingestion-config")["metadata"]["resourceVersion"] ==
                self.cleanup_config_version and self.resource("cronjob", "source-importer")["spec"] ==
                self.cleanup_importer_spec, "Ingestion configuration changed after preflight.")
        worker = Path(__file__).with_name("fastdb_bench_cleanup.py").read_text(encoding="utf-8")
        # Use the shell pod's database access and pass both manifests on stdin.
        with tempfile.TemporaryFile(mode="w+", encoding="utf-8") as cleanup_input, \
             (self.directory / "cleanup.log").open("w", encoding="utf-8") as output:
            names = ["alert-manifest.jsonl"]
            if self.args.controlled_imports and self.summary.get("created_root_manifest"):
                names.append(self.summary["created_root_manifest"])
            for name in names:
                path = self.directory / name
                if path.exists():
                    with path.open(encoding="utf-8") as entries:
                        shutil.copyfileobj(entries, cleanup_input)
            cleanup_input.seek(0)
            subprocess.run(
                [*self.kubectl, "exec", "-i", "deployment/shell", "--", "/venv/bin/python", "-c", worker,
                 self.directory.name, str(self.args.alerts), self.cleanup_collection, self.cleanup_version,
                 self.cleanup_broker, self.summary["producer_started_at"], self.summary["consumer_drained_at"]],
                stdin=cleanup_input, stdout=output, stderr=subprocess.PIPE, text=True, check=True, timeout=300,
            )
        self.summary["cleanup_status"] = "completed"

    def read_root_snapshot(self, object_ids=None):
        """Read all root IDs before publishing, or only the run's links afterward."""
        query = """
import json, sys
import db, util
ids = json.load(sys.stdin)
version = util.base_procver_id(sys.argv[1], "diaobject") if ids is not None else None
with db.DBCon() as conn:
    conn.execute_nofetch("SET TRANSACTION READ ONLY")
    if ids is None:
        rows, _ = conn.execute("SELECT id FROM root_diaobject")
    else:
        rows, _ = conn.execute(
            "SELECT diaobjectid, rootid FROM diaobject "
            "WHERE base_procver_id=%(version)s AND diaobjectid=ANY(%(ids)s)",
            {"version": version, "ids": ids},
        )
print(json.dumps(rows, default=str))
"""
        result = subprocess.run(
            [*self.kubectl, "exec", "-i", "deployment/shell", "--", "/venv/bin/python", "-c", query,
             self.controlled_object_version],
            input=json.dumps(object_ids), capture_output=True, text=True, check=True,
            timeout=min(120, self.remaining()),
        )
        return json.loads(result.stdout)

    def save_created_roots(self, manifest, baseline_roots):
        """Save only run-linked roots that appeared during the controlled import."""
        with manifest.open(encoding="utf-8") as entries:
            object_ids = {json.loads(line)["diaobjectid"] for line in entries}
        linked = self.read_root_snapshot(sorted(object_ids))
        require(len(linked) == len(object_ids) and {object_id for object_id, _ in linked} == object_ids,
                "The root snapshot does not contain exactly the benchmark's objects.")
        created = {(object_id, str(UUID(root_id))) for object_id, root_id in linked if root_id}
        created = {(object_id, root_id) for object_id, root_id in created if root_id not in baseline_roots}
        self.summary["created_root_records"] = len(created)
        if created:
            path = self.directory / "created-roots.jsonl"
            with path.open("w", encoding="utf-8") as output:
                for object_id, root_id in sorted(created):
                    output.write(json.dumps({"diaobjectid": object_id, "rootid": root_id}) + "\n")
            self.summary["created_root_manifest"] = path.name

    def save_summary(self):
        """Write the final status and timing metadata to the run directory."""
        manifest = self.directory / "alert-manifest.jsonl"
        if "alerts_acknowledged" not in self.summary and manifest.exists():
            self.summary["alert_manifest"] = manifest.name
            with manifest.open(encoding="utf-8") as entries:
                self.summary["alerts_acknowledged"] = sum(line.endswith("\n") for line in entries)
        self.summary["finished_at"] = utc_now()
        self.summary["elapsed_seconds"] = round(time.monotonic() - self.start, 3)
        (self.directory / "summary.json").write_text(json.dumps(self.summary, indent=2) + "\n", encoding="utf-8")
