"""Run LASS and collect the logs used to measure FASTDB ingestion."""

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
import tempfile
import time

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

    def command(self, *args, check=True):
        """Capture command output within the remaining run budget."""
        return subprocess.run(args, check=check, capture_output=True, text=True,
                              errors="replace", timeout=min(30, self.remaining()))

    def kube(self, *args, check=True):
        """Run kubectl against the context and namespace chosen for this run."""
        return self.command(*self.kubectl, *args, check=check).stdout

    def resource(self, *args):
        """Read a Kubernetes resource as a Python object."""
        return json.loads(self.kube("get", *args, "-o", "json"))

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

    def run(self):
        """Hold the LASS lock through preflight, publishing, and log collection."""
        # LASS uses a fixed host port and topic, so the lock is per host.
        with open(Path(tempfile.gettempdir()) / "fastdb-bench-lass.lock", "a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise BenchmarkError("Another benchmark on this host is using LASS.") from None
            self.preflight()
            manifest = self.directory / "alert-manifest.jsonl"
            lass = [*self.lass_command, str(self.args.alerts), str(manifest)]
            if self.args.batch_size is not None:
                lass.extend(["-b", str(self.args.batch_size)])
            self.summary["producer_command"] = lass
            self.ingest(lass)
            self.summary["status"] = "completed"

    def cleanup(self):
        """Run the scoped database cleanup only after saving the report and manifest."""
        require(self.summary["status"] == "completed" and self.summary["report_status"] == "generated" and
                self.summary.get("alerts_acknowledged") == self.args.alerts,
                "Cleanup requires a completed run, timing report, and complete acknowledgement manifest.")
        namespace = self.resource("namespace", self.args.namespace)["metadata"]
        require(namespace["uid"] == self.cleanup_namespace_uid and
                namespace.get("labels", {}).get("fastdb-benchmark-cleanup") == "enabled",
                "Cleanup target changed after preflight.")
        require(self.resource("configmap", "ingestion-config")["metadata"]["resourceVersion"] ==
                self.cleanup_config_version and self.resource("cronjob", "source-importer")["spec"] ==
                self.cleanup_importer_spec, "Ingestion configuration changed after preflight.")
        worker = Path(__file__).with_name("fastdb_bench_cleanup.py").read_text(encoding="utf-8")
        # Use the shell pod's database access and pass the exact run IDs on stdin.
        with (self.directory / "alert-manifest.jsonl").open(encoding="utf-8") as manifest, \
             (self.directory / "cleanup.log").open("w", encoding="utf-8") as output:
            subprocess.run(
                [*self.kubectl, "exec", "-i", "deployment/shell", "--", "/venv/bin/python", "-c", worker,
                 self.directory.name, str(self.args.alerts), self.cleanup_collection, self.cleanup_version,
                 self.cleanup_broker, self.summary["producer_started_at"], self.summary["consumer_drained_at"]],
                stdin=manifest, stdout=output, stderr=subprocess.PIPE, text=True, check=True, timeout=300,
            )
        self.summary["cleanup_status"] = "completed"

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
