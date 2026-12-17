[![zdbdump](https://github.com/mbuechner/zdbdump/actions/workflows/zdbdump.yml/badge.svg)](https://github.com/mbuechner/zdbdump/actions/workflows/zdbdump.yml)

# zdbdump

DNB RDF/XML snapshot + OAI-PMH deltas (`zdb`, `RDFxml`) → MVStore → `zdb_lds.rdf.gz`. Replay starts at the snapshot's UTC data state (`Stand`). The finished dump is published atomically.

## Run

Amazon Corretto 25 LTS. Start with `./mvnw spring-boot:run` or `.\mvnw.cmd spring-boot:run` on Windows.

```bash
docker build --platform linux/amd64 -t zdbdump .
docker run --rm --read-only -p 127.0.0.1:8080:8080 -v zdbdump-data:/home/zdbdump/data zdbdump
```

The HTTP server and scheduler share one JVM. Tomcat writes to `/tmp` and MVStore needs exclusive access to `/home/zdbdump/data`. Use writable volumes for both and persist the data volume. The image runs as `10001:10001` and also supports an arbitrary UID in group 0. Generation runs at 04:00 local time by default. Set `SCHEDULER_ENABLED=false` for manual runs only. See [environment template](.env.example) and [application defaults](src/main/resources/application.properties).

## HTTP

- `GET /` lists download URLs and timestamps. `GET /{filename}` and `HEAD /{filename}` support `If-Modified-Since`.
- `GET /actuator/health` reports health.
- `POST /createdump` queues a run (`202`). Set `ZDBDUMP_SECURITY_USER` and `ZDBDUMP_SECURITY_PASSWORD` to enable it.

```bash
curl -u operator -X POST -H 'X-ZDBDUMP-TRIGGER: true' http://localhost:8080/createdump
```

## Build and release

`./mvnw -B -ntp clean verify` runs the Java 25 tests and produces `target/zdbdump.jar` and the application CycloneDX inventory. `./mvnw site` builds the [project documentation](https://mbuechner.github.io/zdbdump/).

[Renovate](renovate.json) uses the [Digestwerk preset](https://github.com/mbuechner/digestwerk/blob/main/default.json). Docker digest and Maven patch PRs can merge automatically after the required `zdbdump / checks` on an up-to-date branch. Review [major versions](https://github.com/mbuechner/zdbdump/pull/9), workflow pins and MVStore separately. The PRs below used self-hosted Renovate CLI 45.39.1 (`renovate mbuechner/zdbdump`). Recurring updates need a runner or app with access to this repository.

The [caller](.github/workflows/zdbdump.yml) publishes the GitHub release `zdbdump-<commit>` and builds its root Dockerfile once for `linux/amd64`. Daily at 08:17 Europe/Berlin it rescans the stored candidate. Syft must find RPMs and embedded Tomcat. Trivy blocks every CRITICAL and fixable HIGH. HTTP 200 on `/actuator/health` and Cosign verification of the image and CycloneDX attestation precede `verified`. A persistent failure keeps one issue open.

```bash
image=ghcr.io/mbuechner/zdbdump/zdbdump
digest=$(regctl image digest "$image:verified")
identity=(--certificate-identity https://github.com/mbuechner/digestwerk/.github/workflows/delivery.yml@7e48df2b2f191fb5dbe00f4e831a1635a78dc388
          --certificate-oidc-issuer https://token.actions.githubusercontent.com
          --certificate-github-workflow-repository mbuechner/zdbdump)
cosign verify "${identity[@]}" "$image@$digest"
cosign verify-attestation "${identity[@]}" --type cyclonedx "$image@$digest" >/dev/null
gh workflow run zdbdump.yml --ref main                     # reconcile the current release
gh workflow run zdbdump.yml --ref main -f digest="$digest" # audit only
```

The previous package's `latest` and `tagged` tags are frozen. Registry-only delivery is the default. No test namespace was approved. Live [OpenShift](https://github.com/mbuechner/digestwerk/blob/main/openshift/README.md) import, trigger, rollback and pod `imageID` remain untested. Set `DIGESTWERK_REGISTRY_ONLY=false` only with a dedicated namespace, writable volumes and `ZDBDUMP_OPENSHIFT_KUBECONFIG`.

### Delivery evidence · 17 December 2026

| Change | Observed result |
|---|---|
| [First scan](https://github.com/mbuechner/zdbdump/actions/runs/50028416149) and [repeat](https://github.com/mbuechner/zdbdump/actions/runs/50028973331) | Same `sha256:37c248665f8b48b3e2246ba4586004f329909ec7db248603ff95069765ee7e14`, 18 fixable HIGHs, one [issue](https://github.com/mbuechner/zdbdump/issues/6) with no comments. |
| [Expat fix](https://github.com/mbuechner/zdbdump/pull/7), then [base digest only](https://github.com/mbuechner/zdbdump/pull/8) | [One build](https://github.com/mbuechner/zdbdump/actions/runs/50029603497), [zero on rescan](https://github.com/mbuechner/zdbdump/actions/runs/50030245616). Both verified `sha256:0909908b8552bc2e325e0b092e3df223c836514e35bf373cee7e4bdb6c60c96b`. |
| [Renovate #12](https://github.com/mbuechner/zdbdump/pull/12) · Tomcat 11.0.27 → 11.0.30 | [Checks](https://github.com/mbuechner/zdbdump/actions/runs/50031125093) → [published release](https://github.com/mbuechner/zdbdump/releases/tag/zdbdump-745061ea241073db7f3d18364064cdd6f1cefc8b) → [signed image](https://github.com/mbuechner/zdbdump/actions/runs/50031250183) `sha256:6bad53912144fece5e18b1837f503a24d9e7877168eb7e66beec1d68705f8acb`. Syft found 57 Maven and 144 RPM components. Trivy reported seven MEDIUMs and no blockers. |
| [Local Podman drill](proof/rollout.json) | Three holds kept `rolling` at `0909908b…` with one simulated alert. An intentionally wrong path returned 404. Rollback restored `0909908b…`, `UP` and pod `imageID` `sha256:5ba86c0d1958df580270ccb6bfb9d7629fcfc21cba2998ec4ac1e7efed7f1b60`. The local retry skipped the withdrawn image. GHCR stayed at `6bad5391…`. |

Replay the [drill](.github/scripts/check-rollout.py) with Podman, regctl, Cosign, Python and the 30-day Actions artifacts. Only the disposable loopback registry receives tag changes.

```bash
mkdir -p tmp
git clone https://github.com/mbuechner/digestwerk.git tmp/digestwerk
git -C tmp/digestwerk checkout --detach 7e48df2b2f191fb5dbe00f4e831a1635a78dc388
for id in 50028416149 50029603497 50031250183; do
  gh run download "$id" -p 'evidence-zdbdump-*' -D "tmp/$id"
done
PYTHONPATH=tmp/digestwerk python3 .github/scripts/check-rollout.py tmp/50028416149 tmp/50029603497 tmp/50031250183
```

## GND utility

[`GndOldAuthMain`](src/main/java/de/ddb/labs/zdbdump/tools/gnd/GndOldAuthMain.java) exports JSON-LD and `current|former` mappings. Pass `--beacon` for `former||current`.
