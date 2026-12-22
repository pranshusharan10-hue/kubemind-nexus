"""Bounded local infrastructure commands and ownership checks."""

import json
import hashlib
import os
import re
import shutil
import socket
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from ..config import NexusError

CLUSTER = "kubemind-nexus"
NAMESPACE = "kubemind-lab"
CONTEXT = f"kind-{CLUSTER}"
SERVICES = ("gateway", "checkout", "inventory", "payment")
IMAGE = "kubemind-nexus-lab:0.2.0"
PART_OF = "kubemind-nexus"
KIND_VERSION = "v0.33.0"
NODE_MINOR = 36
PROMETHEUS = "prom/prometheus:v3.5.0"
COLLECTOR = "otel/opentelemetry-collector-contrib:0.123.0"


class LabError(NexusError):
    pass


def tool(root: Path, name: str) -> str:
    local = root / "tools" / (name + (".exe" if os.name == "nt" else ""))
    found = str(local) if local.is_file() else shutil.which(name)
    if not found:
        raise LabError(f"{name} is missing; see docs/kubernetes.md")
    return found


def command(args: list[str], *, timeout: float = 30, input_text: str | None = None) -> str:
    try:
        result = subprocess.run(args, input=input_text, capture_output=True, text=True,
                                encoding="utf-8", errors="replace", timeout=timeout, check=False)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise LabError(f"{Path(args[0]).name} failed or timed out ({timeout:g}s)") from exc
    if result.returncode:
        # Avoid accidentally printing tokens or kubeconfig content.
        detail = result.stderr.strip().splitlines()[-1:] if "token" not in args else []
        raise LabError(f"{Path(args[0]).name} exited {result.returncode}: {' '.join(detail)[:300]}")
    return result.stdout.strip()


def json_command(args: list[str], *, timeout: float = 30) -> dict:
    return json.loads(command(args, timeout=timeout))


class Lab:
    def __init__(self, root: Path | None = None):
        self.root = (root or Path.cwd()).resolve()
        self.state = self.root / ".lab"
        self.config = self.state / "kubeconfig"
        self.owner = self.state / "ownership.json"

    def docker(self, *args: str, timeout: float = 30) -> str:
        return command([tool(self.root, "docker"), *args], timeout=timeout)

    def kind(self, *args: str, timeout: float = 30) -> str:
        return command([tool(self.root, "kind"), *args], timeout=timeout)

    def kubectl_args(self, config: Path | None = None) -> list[str]:
        return [
            tool(self.root, "kubectl"), "--kubeconfig", str(config or self.config),
            "--context", CONTEXT, "--namespace", NAMESPACE, "--request-timeout=15s",
        ]

    def kubectl(self, *args: str, timeout: float = 30, input_text: str | None = None) -> str:
        return command([*self.kubectl_args(), *args], timeout=timeout, input_text=input_text)

    def local_docker(self) -> None:
        endpoint = self.docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
        # DOCKER_HOST overrides the active context unless DOCKER_CONTEXT is set.
        if os.getenv("DOCKER_HOST") and not os.getenv("DOCKER_CONTEXT"):
            endpoint = os.environ["DOCKER_HOST"]
        if not endpoint.startswith(("npipe://", "unix://")):
            raise LabError("Docker endpoint must be local (named pipe or Unix socket)")

    def preflight(self) -> dict:
        import sys

        result = {"python": sys.version.split()[0], "virtual_environment": sys.prefix != sys.base_prefix,
                  "disk_free_gib": round(shutil.disk_usage(self.root).free / 2**30, 2),
                  "ports": "temporary loopback ports allocated by kubectl"}
        issues = []
        if (sys.version_info[:2] != (3, 12)
                or Path(sys.prefix).resolve() != (self.root / ".venv").resolve()):
            issues.append("Expected project-local Python 3.12 virtual environment")
        try:
            self.local_docker()
            result["docker_client"] = self.docker("version", "--format", "{{.Client.Version}}")
            info = json.loads(self.docker("info", "--format", "{{json .}}"))
            result.update(docker_engine=info["ServerVersion"], docker_os=info["OSType"],
                          docker_cpus=info["NCPU"], docker_memory_gib=round(info["MemTotal"]/2**30, 2))
            if info["OSType"] != "linux":
                issues.append("Docker must use Linux containers")
            if info["NCPU"] < 2 or info["MemTotal"] < 3 * 2**30:
                issues.append("At least 2 Docker CPUs and 3 GiB RAM are required")
        except (LabError, ValueError, KeyError) as exc:
            issues.append(f"Docker unavailable: {exc}")
        try:
            result["kind"] = self.kind("version")
            if KIND_VERSION not in result["kind"]:
                issues.append(f"Expected kind {KIND_VERSION}")
        except LabError as exc:
            issues.append(str(exc))
        try:
            info = json_command([tool(self.root, "kubectl"), "version", "--client", "-o", "json"])
            version = info["clientVersion"]
            result["kubectl"] = version["gitVersion"]
            if version["major"] != "1" or abs(int(version["minor"].rstrip("+")) - NODE_MINOR) > 1:
                issues.append("kubectl version must be within one minor of Kubernetes 1.36")
        except (LabError, ValueError, KeyError) as exc:
            issues.append(f"kubectl unavailable: {exc}")
        if result["disk_free_gib"] < 5:
            issues.append("At least 5 GiB free disk space is required")
        try:
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
            result["loopback_port_available"] = True
        except OSError:
            result["loopback_port_available"] = False
            issues.append("No loopback port could be allocated")
        try:
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 8000))
            result["api_port_8000_available"] = True
        except OSError:
            result["api_port_8000_available"] = False
        result["issues"] = issues
        result["ready"] = not issues
        return result

    def clusters(self) -> set[str]:
        self.local_docker()
        return set(self.kind("get", "clusters").splitlines())

    def node(self) -> tuple[str, str]:
        nodes = self.kind("get", "nodes", "--name", CLUSTER).splitlines()
        if nodes != [f"{CLUSTER}-control-plane"]:
            raise LabError("Unexpected kind node identity")
        info = json.loads(self.docker("inspect", nodes[0]))[0]
        labels = info["Config"]["Labels"]
        if labels.get("io.x-k8s.kind.cluster") != CLUSTER:
            raise LabError("Kind node label does not match the project cluster")
        ports = info["NetworkSettings"]["Ports"]["6443/tcp"]
        loopback = [p["HostPort"] for p in ports if p["HostIp"] == "127.0.0.1"]
        if len(loopback) != 1:
            raise LabError("Expected exactly one loopback API server port")
        return info["Id"], f"https://127.0.0.1:{loopback[0]}"

    def validate_context(self, server: str) -> None:
        config = json.loads(self.kubectl("config", "view", "--minify", "-o", "json"))
        contexts = config.get("contexts", [])
        clusters = config.get("clusters", [])
        if (config.get("current-context") != CONTEXT or len(contexts) != 1
                or contexts[0]["name"] != CONTEXT or len(clusters) != 1
                or clusters[0]["cluster"]["server"] != server):
            raise LabError("Kubeconfig context or API server does not match the project node")

    def verify(self) -> None:
        if CLUSTER not in self.clusters() or not self.owner.is_file() or not self.config.is_file():
            raise LabError("No verified project lab; run lab up")
        owner = json.loads(self.owner.read_text(encoding="utf-8"))
        node_id, server = self.node()
        if owner.get("node_id") != node_id:
            raise LabError("Existing kind cluster is not the recorded project-owned node")
        self.validate_context(server)
        namespace = json.loads(self.kubectl("get", "namespace", NAMESPACE, "-o", "json"))
        metadata = namespace["metadata"]
        if (metadata.get("uid") != owner.get("namespace_uid")
                or metadata.get("annotations", {}).get("kubemind.io/owner") != owner.get("token")
                or metadata.get("labels", {}).get("app.kubernetes.io/part-of") != PART_OF):
            raise LabError("Namespace ownership marker does not match")

    def create(self) -> bool:
        if CLUSTER in self.clusters():
            self.verify()
            return False
        self.state.mkdir(parents=True, exist_ok=True)
        if self.owner.exists() or self.config.exists():
            # A previously deleted project cluster can be recreated; a foreign cluster
            # with the same name would already have been rejected above.
            self.owner.unlink(missing_ok=True)
            self.config.unlink(missing_ok=True)
        self.kind("create", "cluster", "--name", CLUSTER, "--config",
                  str(self.root / "lab/kind.yaml"), "--kubeconfig", str(self.config),
                  "--wait", "180s", timeout=480)
        node_id, server = self.node()
        self.validate_context(server)
        token = uuid4().hex
        namespace = {"apiVersion": "v1", "kind": "Namespace", "metadata": {
            "name": NAMESPACE, "labels": {"app.kubernetes.io/part-of": PART_OF},
            "annotations": {"kubemind.io/owner": token},
        }}
        self.kubectl("create", "-f", "-", input_text=json.dumps(namespace))
        uid = json.loads(self.kubectl("get", "namespace", NAMESPACE, "-o", "json"))["metadata"]["uid"]
        self.owner.write_text(json.dumps({"node_id": node_id, "namespace_uid": uid, "token": token}),
                              encoding="utf-8")
        self.verify()
        return True

    def up(self) -> dict:
        readiness = self.preflight()
        if not readiness["ready"]:
            raise LabError("; ".join(readiness["issues"]))
        created = self.create()
        self.verify()
        # Docker's layer cache avoids rebuilding unchanged dependencies and source.
        fingerprint = hashlib.sha256()
        for filename in ("Dockerfile", "requirements.txt", "workload.py", "faults.py"):
            fingerprint.update((self.root / "lab" / filename).read_bytes())
        build_hash = fingerprint.hexdigest()
        built = self.state / "built-image"
        try:
            existing_image = self.docker("image", "inspect", "--format", "{{.Id}}", IMAGE)
        except LabError:
            existing_image = ""
        if not built.exists() or built.read_text().strip() != f"{build_hash}:{existing_image}":
            self.docker("build", "-f", str(self.root / "lab/Dockerfile"),
                        "-t", IMAGE, str(self.root), timeout=600)
        image_id = self.docker("image", "inspect", "--format", "{{.Id}}", IMAGE)
        built.write_text(f"{build_hash}:{image_id}", encoding="utf-8")
        loaded = self.state / "loaded-image"
        if created or not loaded.exists() or loaded.read_text().strip() != image_id:
            self.kind("load", "docker-image", IMAGE, "--name", CLUSTER, timeout=180)
            loaded.write_text(image_id, encoding="utf-8")
        # Apply a content-derived template annotation so updated image layers roll pods.
        manifest = json.loads((self.root / "lab/workloads.json").read_text(encoding="utf-8"))
        configs = {item["metadata"]["name"]: item["data"] for item in manifest["items"]
                   if item["kind"] == "ConfigMap"}
        for item in manifest["items"]:
            if item["kind"] == "Deployment" and item["spec"]["template"]["spec"]["containers"][0]["image"] == IMAGE:
                item["spec"]["template"]["metadata"].setdefault("annotations", {})[
                    "kubemind.io/image-id"] = image_id
            if item["kind"] == "Deployment" and item["metadata"]["name"] + "-config" in configs:
                config_data = configs[item["metadata"]["name"] + "-config"]
                item["spec"]["template"]["metadata"].setdefault("annotations", {})[
                    "kubemind.io/config-sha"] = hashlib.sha256(
                        json.dumps(config_data, sort_keys=True).encode()
                    ).hexdigest()
        self.verify()
        self.kubectl("apply", "-f", "-", input_text=json.dumps(manifest))
        for name in (*SERVICES, "prometheus", "collector", "trace-store"):
            self.kubectl("rollout", "status", f"deployment/{name}", "--timeout=180s", timeout=195)
        return self.status()

    def status(self) -> dict:
        self.verify()
        pods = json.loads(self.kubectl("get", "deployments", "-o", "json"))["items"]
        workloads = {p["metadata"]["name"]: {"ready": p.get("status", {}).get("readyReplicas", 0),
                     "desired": p["spec"].get("replicas", 1)} for p in pods}
        return {"cluster": CLUSTER, "namespace": NAMESPACE, "workloads": workloads}

    def down(self) -> None:
        self.verify()
        self.kind("delete", "cluster", "--name", CLUSTER, "--kubeconfig", str(self.config),
                  timeout=180)
        self.owner.unlink(missing_ok=True)
        self.config.unlink(missing_ok=True)
        (self.state / "loaded-image").unlink(missing_ok=True)

    @contextmanager
    def reader(self):
        """Issue a short-lived namespaced ServiceAccount credential for read-only polling."""
        self.verify()
        config = json.loads(self.kubectl("config", "view", "--raw", "--minify", "-o", "json"))
        token = self.kubectl("create", "token", "telemetry-reader", "--duration=15m")
        config["users"] = [{"name": "telemetry-reader", "user": {"token": token}}]
        config["contexts"][0]["context"]["user"] = "telemetry-reader"
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", suffix=".kubeconfig",
                                         dir=self.state, delete=False) as file:
            json.dump(config, file)
            path = Path(file.name)
        try:
            yield [*self.kubectl_args(path)]
        finally:
            path.unlink(missing_ok=True)

    @contextmanager
    def forward(self, service: str, port: int):
        control = service in {"checkout", "inventory", "payment"} and port == 8081
        if not control and service not in {"gateway", "prometheus", "collector", "trace-store"}:
            raise LabError("Unsupported forward target")
        self.verify()
        args = [*self.kubectl_args(), "port-forward", "--address", "127.0.0.1",
                f"{'deployment' if control else 'service'}/{service}", f":{port}"]
        with tempfile.TemporaryFile(mode="w+b", dir=self.state) as log:
            proc = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
            try:
                deadline = time.monotonic() + 20
                while time.monotonic() < deadline:
                    log.seek(0)
                    output = log.read().decode("utf-8", errors="replace")
                    match = re.search(r"Forwarding from 127\.0\.0\.1:(\d+)", output)
                    if match:
                        local_port = int(match.group(1))
                        with socket.create_connection(("127.0.0.1", local_port), timeout=2):
                            pass
                        yield f"http://127.0.0.1:{local_port}"
                        return
                    if proc.poll() is not None:
                        raise LabError(f"Port-forward {service} failed")
                    time.sleep(0.2)
                raise LabError(f"Port-forward {service} timed out")
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait(timeout=5)

