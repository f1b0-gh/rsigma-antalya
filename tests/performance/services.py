"""Owned, isolated, resource-capped services for the performance fixture."""

import json
from pathlib import Path
import subprocess
import time
import uuid
import requests

# Keep the exact qualified digest; do not pull mutable tags.
CH_IMAGE = "altinity/clickhouse-server@sha256:aec9534624af9142abe87aab1b51ff5bcca9e74ca3b7e58fead2c1ec5e157cdf"
ES_IMAGE = "docker.elastic.co/elasticsearch/elasticsearch@sha256:79b4f1de4c15e6eca824723086a51e5934406d614d410cc11be77748cafac537"


class ServiceError(RuntimeError):
    pass


def command(args, **kwargs):
    return subprocess.run(
        args, check=True, text=True, capture_output=True, timeout=180, **kwargs
    ).stdout.strip()


class Services:
    def __init__(self, output):
        self.output = Path(output)
        self.prefix = "rsigma-perf-" + uuid.uuid4().hex[:12]
        self.names = []
        self.network = False
        self.session = requests.Session()
        self.session.trust_env = False

    def __enter__(self):
        try:
            self.network = True
            command(["docker", "network", "create", "--internal", self.prefix])
            for suffix, image, env in [
                ("ch", CH_IMAGE, {"CLICKHOUSE_SKIP_USER_SETUP": "1"}),
                (
                    "es",
                    ES_IMAGE,
                    {
                        "discovery.type": "single-node",
                        "xpack.security.enabled": "false",
                        "ES_JAVA_OPTS": "-Xms768m -Xmx768m",
                        "cluster.routing.allocation.disk.threshold_enabled": "false",
                    },
                ),
            ]:
                name = self.prefix + "-" + suffix
                args = [
                    "docker",
                    "run",
                    "-d",
                    "--rm",
                    "--name",
                    name,
                    "--network",
                    self.prefix,
                    "--memory",
                    "1536m",
                    "--memory-swap",
                    "1536m",
                    "--cpus",
                    "2",
                ]
                for key, value in env.items():
                    args += ["-e", key + "=" + value]
                self.names.append(name)
                command([*args, image])
                info = json.loads(command(["docker", "inspect", name]))[0]
                ip = info["NetworkSettings"]["Networks"][self.prefix]["IPAddress"]
                setattr(
                    self,
                    suffix,
                    "http://" + ip + (":" + str(8123 if suffix == "ch" else 9200)),
                )
            deadline = time.monotonic() + 120
            for kind in ["ch", "es"]:
                endpoint = getattr(self, kind) + ("/ping" if kind == "ch" else "/")
                while True:
                    try:
                        r = self.session.get(endpoint, timeout=2)
                        if r.status_code == 200:
                            break
                    except requests.RequestException:
                        pass
                    if time.monotonic() >= deadline:
                        raise ServiceError("Service readiness deadline: " + kind)
                    time.sleep(0.5)
            self.metadata = {
                "images": {"antalya": CH_IMAGE, "elasticsearch": ES_IMAGE},
                "limits": {
                    "cpus": 2,
                    "memory_bytes": 1536 * 1024**2,
                    "swap_extra_bytes": 0,
                    "es_heap_bytes": 768 * 1024**2,
                },
                "elasticsearch": self.es_request("GET", "/"),
                "antalya": self.ch_query("SELECT version() FORMAT TSVRaw").strip(),
                "network": self.prefix,
            }
            (self.output / "services.json").write_text(
                json.dumps(self.metadata, indent=2) + "\n"
            )
            return self
        except BaseException as error:
            self.__exit__(type(error), error, error.__traceback__)
            raise

    def ch_query(self, sql, rows=None):
        settings = {
            "max_threads": "2",
            "max_memory_usage": str(1024**3),
            "max_execution_time": "60",
            "max_query_size": str(1024**2),
            "use_query_cache": "0",
            "use_query_condition_cache": "0",
            "use_uncompressed_cache": "0",
            "enable_filesystem_cache": "0",
        }
        if rows is None:
            r = self.session.post(
                self.ch, params=settings, data=sql.encode(), timeout=90
            )
        else:
            r = self.session.post(
                self.ch, params=dict(settings, query=sql), data=rows, timeout=90
            )
        if r.status_code != 200:
            raise ServiceError(
                "Antalya HTTP " + str(r.status_code) + ": " + r.text[:3000]
            )
        return r.text

    def es_request(self, method, path, body=None, raw=None):
        r = self.session.request(
            method,
            self.es + path,
            json=body if raw is None else None,
            data=raw,
            headers={"Content-Type": "application/x-ndjson"}
            if raw is not None
            else None,
            timeout=90,
        )
        if not r.ok:
            raise ServiceError(
                "Elasticsearch HTTP " + str(r.status_code) + ": " + r.text[:3000]
            )
        if r.headers.get("Warning"):
            raise ServiceError(
                "Elasticsearch response warning: " + r.headers["Warning"][:3000]
            )
        return r.json()

    def __exit__(self, *exc):
        cleanup = []

        def attempt(resource, action):
            try:
                action()
                cleanup.append({"resource": resource, "exit": 0})
            except (OSError, subprocess.SubprocessError) as error:
                cleanup.append(
                    {
                        "resource": resource,
                        "exit": 1,
                        "type": type(error).__name__,
                        "message": str(error),
                    }
                )

        def logs(name):
            result = subprocess.run(
                ["docker", "logs", name],
                text=True,
                capture_output=True,
                timeout=20,
                check=True,
            )
            (self.output / (name.rsplit("-", 1)[-1] + "-server.log")).write_text(
                result.stdout + result.stderr
            )

        def remove(args):
            subprocess.run(args, capture_output=True, text=True, timeout=30, check=True)

        try:
            for name in reversed(self.names):
                attempt(name + ":logs", lambda name=name: logs(name))
                attempt(name, lambda name=name: remove(["docker", "rm", "-fv", name]))
            if self.network:
                attempt(
                    self.prefix,
                    lambda: remove(["docker", "network", "rm", self.prefix]),
                )
        finally:
            self.session.close()
        # Keep failed resource names available for diagnosis; no broad Docker pruning.
        try:
            (self.output / "cleanup.json").write_text(
                json.dumps(cleanup, indent=2) + "\n"
            )
        except OSError as error:
            if not exc or exc[0] is None:
                raise ServiceError("Could not save cleanup evidence") from error
            return False
        if any(r["exit"] for r in cleanup) and (not exc or exc[0] is None):
            raise ServiceError(
                "Owned service cleanup or diagnostics failed; see cleanup.json"
            )
        return False
