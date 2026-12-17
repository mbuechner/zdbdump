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

[Renovate](renovate.json) uses the [Digestwerk preset](https://github.com/mbuechner/digestwerk/blob/main/default.json). Require `zdbdump / checks` on `main` before merging digest or Maven patch PRs. Review major updates, workflow pins and MVStore separately.

The [caller](.github/workflows/zdbdump.yml) publishes the GitHub release `zdbdump-<commit>` and builds its root Dockerfile once for `linux/amd64`. Daily at 08:17 Europe/Berlin it rescans the stored candidate. Syft must find RPMs and embedded Tomcat. Trivy blocks every CRITICAL and fixable HIGH. HTTP 200 on `/actuator/health` and Cosign verification of the image and CycloneDX attestation precede `verified`. A persistent failure keeps one issue open.

```bash
image=ghcr.io/mbuechner/zdbdump/zdbdump
digest=$(regctl image digest "$image:verified")
gh workflow run zdbdump.yml --ref main                     # reconcile the current release
gh workflow run zdbdump.yml --ref main -f digest="$digest" # audit only
```

The previous package's `latest` and `tagged` tags are frozen. Registry-only delivery is the default. Keep it enabled until a dedicated test namespace, writable volumes and `ZDBDUMP_OPENSHIFT_KUBECONFIG` are available. Only then set `DIGESTWERK_REGISTRY_ONLY=false` for `rolling` and [OpenShift](https://github.com/mbuechner/digestwerk/blob/main/openshift/README.md).

## GND utility

[`GndOldAuthMain`](src/main/java/de/ddb/labs/zdbdump/tools/gnd/GndOldAuthMain.java) exports JSON-LD and `current|former` mappings. Pass `--beacon` for `former||current`.
