"""Replay three zdbdump Actions reports in a disposable registry and Podman pod."""

import json
import os
import sys
import tempfile
import time
from contextlib import ExitStack
from datetime import date
from pathlib import Path
from urllib.error import HTTPError

from delivery.audit import Inspector, check_sbom, evaluate
from delivery.cluster import RolloutFailure
from delivery.publish import reconcile
from delivery.tools import Registry, run
from tests.registry_acceptance import REGISTRY, PodCluster
from tests.test_delivery import MemoryIssues


SOURCE = Registry("ghcr.io/mbuechner/zdbdump/zdbdump")
APP = "pkg:maven/org.apache.tomcat.embed/tomcat-embed-core@"
HEALTH = "/actuator/health"


class ServicePod(PodCluster):
    failed_status = None

    def wait_ready(self, value):
        # PodCluster.running checks the requested manifest and the actual container
        # image ID against that manifest's config digest, even after recompression.
        assert self.running() == {value}
        for _ in range(30):
            try:
                if self.read(HEALTH)["status"] == "UP":
                    break
            except OSError:
                pass
            time.sleep(1)
        else:
            raise RuntimeError(f"Unexpected startup failure for {value}")
        if value == self.bad_probe:
            try:
                self.read("/missing-readiness")
            except HTTPError as exc:
                self.failed_status = exc.code
                assert exc.code == 404
                raise RolloutFailure("Injected probe returned HTTP 404") from exc
            raise RuntimeError("The invalid probe did not fail")


class Reports:
    def __init__(self):
        self.blockers = {}
        self.sbom = {}

    def load(self, directory):
        path, = Path(directory).rglob("*.trivy.json")
        report = json.loads(path.read_bytes())
        value = "sha256:" + path.name.split(".")[0]
        assert report["ArtifactName"] == SOURCE.ref(value)
        self.blockers[value] = evaluate(report, [], date.today())[0]
        self.sbom[value] = path.with_name(value[7:] + ".cdx.json")
        check_sbom(json.loads(self.sbom[value].read_bytes()), APP)
        return value

    def scan(self, value):
        return self.blockers[value]


def exercise(local, pod, reports, blocked, healthy, trial):
    incidents = MemoryIssues()
    inspector = Inspector(SOURCE, None, APP, [], print)

    def approve(value):
        inspector.verify(value, sbom=reports.sbom[value])
        run("regctl", "image", "copy", SOURCE.ref(value), local.image + ":candidate")
        assert local.lookup("candidate") == value

    def deliver(value):
        problems = reconcile(value, local, pod, reports, approve, lambda: True, log=lambda _: None)
        incidents.sync(problems, "http://localhost/test")
        return problems

    assert reports.scan(blocked) and not reports.scan(healthy) and not reports.scan(trial)
    assert healthy != trial
    assert not deliver(healthy)
    observations = []
    for _ in range(3):
        assert deliver(blocked)
        observations.append(local.lookup("rolling"))
        assert observations[-1] == healthy and pod.running() == {healthy}
    assert incidents.writes == ["POST"]
    alerts = incidents.writes.count("POST")
    assert not deliver(healthy) and incidents.issue["state"] == "closed"

    pod.bad_probe = trial
    assert "HTTP 404" in deliver(trial)[0]
    assert local.lookup("withdrawn-" + trial[7:]) == trial
    assert deliver(trial) and pod.attempts == [healthy, trial, healthy]
    assert local.lookup("rolling") == pod.healthy == healthy and pod.running() == {healthy}
    container = json.loads(run("podman", "inspect", pod.container))[0]
    assert container["Pod"] == pod.pod
    return dict(blocked=blocked, consecutive_holds=observations, incident_creations=alerts,
                attempted_rollouts=pod.attempts, withdrawn=trial, failed_probe_http=pod.failed_status,
                restored=pod.healthy, pod=pod.pod, imageID="sha256:" + container["Image"].removeprefix("sha256:"),
                manifest_config=local.config_digest(healthy), health=pod.read(HEALTH))


def main():
    if not __debug__ or len(sys.argv) != 4:
        sys.exit("Run python check-rollout.py BLOCKED_DIR HEALTHY_DIR TRIAL_DIR without -O")
    os.environ.update(GITHUB_REPOSITORY="mbuechner/zdbdump",
                      SIGNER_WORKFLOW="mbuechner/digestwerk/.github/workflows/delivery.yml@7e48df2b2f191fb5dbe00f4e831a1635a78dc388")
    reports = Reports()
    values = [reports.load(directory) for directory in sys.argv[1:]]
    with tempfile.TemporaryDirectory() as work, ExitStack() as cleanup:
        cid = run("podman", "run", "-d", "-p", "127.0.0.1::5000", REGISTRY)
        cleanup.callback(run, "podman", "rm", "-f", "-v", cid)
        host = run("podman", "port", cid, "5000/tcp").splitlines()[0]
        assert host.startswith("127.0.0.1:")
        os.environ["REGCTL_CONFIG"] = str(Path(work, "regctl.json"))
        run("regctl", "registry", "set", host, "--tls", "disabled")
        registry = Registry(host + "/test/zdbdump")
        pod = ServicePod(registry)
        cleanup.callback(pod.stop)
        print(json.dumps(exercise(registry, pod, reports, *values), indent=2))


if __name__ == "__main__":
    main()
