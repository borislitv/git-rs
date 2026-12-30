# git-rs application chart

An independent Helm v3/v4 chart with **no chart dependencies**. Kubernetes standard resources run
the stateless backend and an OpenSSH sidecar; optional operator resources are rendered directly.
Chart/app version and the Cargo package version must match.

## Monitoring

Both features are opt-in. For Grafana with a dashboard sidecar and Prometheus
Operator, enable them on the same release:

```yaml
grafana:
  dashboards:
    enabled: true
    namespace: monitoring
    labels: {grafana_dashboard: "1"}
    annotations: {}
monitoring:
  podMonitor:
    enabled: true
    labels: {release: monitoring}
```

By default the ConfigMap lives in the release namespace. An override requires
an existing namespace, installer permissions there and a sidecar watching it.
The ConfigMap name, file and dashboard UID distinguish installations by release
and namespace. Choose a Prometheus data source for this cluster in Grafana.
Set the PodMonitor labels and Prometheus namespace selector to match your
installation. Permit the scraper to read `/metrics` on the named `health`
port (TCP 8081) of serving and optional maintenance Pods. No new Service,
external route or network permission is created. If using another scraper,
set `git_rs_namespace`, `git_rs_release` and `git_rs_component` (`serving` or
`maintenance`) on each target. Without maintenance the last two panels are empty.

## Prerequisites and profiles

| Profile | Values | Required infrastructure |
| --- | --- | --- |
| Application bucket and HTTPS route | `values-example.yaml` | CNPG and bucket provisioner/CRDs, existing retained bucket class and HTTPS object endpoint, SSH/HTTP/CA Secrets, existing Gateway API Gateway |
| Existing services | `values-external.example.yaml` | TLS PostgreSQL primary, HTTPS S3 bucket, PostgreSQL/S3/SSH Secrets |
| Repository-wide blame warming | [`examples/repository-ha.yaml`](examples/repository-ha.yaml) | Two CNPG clusters, Barman Cloud, Ceph RGW/OBC, Gateway and production Secrets; install as described below |

Standard application resources require Kubernetes 1.30+; operators have their own Kubernetes
compatibility requirements. Contract checks use the public schemas from CNPG v1.30.1, Rook
v1.21.1 (OBC), Gateway API v1.7.0 and optional Barman Cloud plugin v0.15.1. The real application smoke test uses k3s
v1.37.2+k3s1 with external test PostgreSQL/S3, not those operators.

`cnpg.enabled` defaults to true. The default Cluster has three instances and synchronous `any 1`
with `dataDurability: required`. `cnpg.spec` is the upstream `Cluster.spec`; absent `bootstrap`,
the chart inserts `initdb` with `postgresql.database`/`username`. Explicit `bootstrap` is passed
through for recovery. Supply matching credentials and CA Secret overrides when restoring.

`objectBucket.enabled` defaults to true. The chart creates only a namespaced ObjectBucketClaim;
the storage platform, bucket class, provisioner and object endpoint already exist. The
platform-managed class **must use `reclaimPolicy: Retain`**. The chart cannot verify that policy
offline: inspect the existing class before installing. It never installs storage infrastructure.

| Value | Default | Contract |
| --- | --- | --- |
| `objectBucket.enabled` | `true` | Create the application claim; disable for external S3 |
| `objectBucket.name` | `<fullname>-packs` | Claim, generated Secret and ConfigMap share this name |
| `objectBucket.storageClassName` | `ceph-bucket` | Existing retained bucket class |
| `objectBucket.bucketName` | empty | Otherwise use `generateBucketName: <claim>` |
| `objectBucket.additionalConfig` | `{}` | Provisioner-specific string map in claim spec |
| `objectBucket.annotations` | `Prune=false,Delete=false` sync option | GitOps deletion protection; Helm keep is always added |
| `s3.endpoint` | empty, **required** | Explicit S3 endpoint; defaults to requiring HTTPS with a matching certificate |
| `s3.allowInClusterHttp` | `false` | Allow HTTP only to a source S3 Service at `<service>.<namespace>.svc.cluster.local` |

The claim-generated ConfigMap supplies `BUCKET_NAME`; its same-named Secret supplies
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. `s3.credentialsSecret` can explicitly override
the credential source. Without a claim, supply `s3.bucket` and `s3.credentialsSecret`.

Set `s3.allowInClusterHttp: true` only for an existing HTTP-only Service on a trusted
cluster network. Use its fully qualified Service hostname and omit `s3.caSecret`.
Requests are signed but the connection is not encrypted. This does not change TLS
verification or the transport policy for separate cache S3 endpoints.

- `cnpg.backup.enabled`: create a Barman ObjectStore/ScheduledBackup and attach its WAL archiver;
  install the plugin separately and provide a nonempty upstream ObjectStore spec. Use a dedicated
  metadata-backup bucket, separate from live Git packs.

CNPG Cluster and bucket claims are kept on uninstall. Keep the platform retention policy and
GitOps protections in place; annotations do not replace storage retention or backups.

### Two PostgreSQL clusters and a continuous warmer

`pgClusters` is a map of names to database, owner and CNPG spec. It replaces the optional
implicit `cnpg` cluster; the chart does not install an operator. The example runs
three instances of `git-source` and three of `git-cache` (required host anti-affinity, synchronous
`ANY 1` in each). The single application `ClusterIP` selects only the three `serving` pods.
`git-rs-warmer` is a separate `Recreate` Deployment with one replica by default. Each backend and the warmer
request 4 CPU/4 GiB and have limits of 16 CPU/16 GiB. Each PostgreSQL instance requests
2 CPU/4 GiB and has limits of 8 CPU/16 GiB.

Serving replicas require three distinct hostnames. The example uses `maxSurge: 0`
and `maxUnavailable: 1` so a rollout can free one of those hosts before scheduling
its replacement. A zero-unavailable rollout needs room on a fourth eligible host.

1. Copy the example values; set real endpoint, CA, Gateway, classes, bucket names, repository
   slug and Git principal. Provide distinct, stable installation UUIDs for `haCache.namespace`
   and `haCache.owner`. Provision the namespace, operators and HTTPS/mTLS path. The pack bucket
   is separate from Barman's source-PG backup bucket. Restore source PostgreSQL **and** live pack
   objects together; cache PostgreSQL can be rebuilt.
2. Provision `git-http` (`credentials`), `git-rgw-ca` (`ca.crt`), `git-source-s3`,
   `git-pg-backup-s3`, and `git-warm-s3` (the two `AWS_*` keys used by OBC). The warm key gets
   only `GetObject` on `repos/<repository-UUID>/operations/*` in the source bucket. CNPG creates
   both app and CA Secrets. In password mode, supply `git-warm-pg` as `kubernetes.io/basic-auth`
   with `username: git_rs_warm` and a `password`; the **source** Cluster creates the matching
   `LOGIN NOINHERIT` role. For a trusted worker, see [reuse of application credentials](#reuse-application-credentials).
   Supply `git-blame-signer` with `key`: exactly 32 random raw bytes shared by all readers
   and the warmer. Restart consumers when rotating the key.
3. Use the `0.1.17` OCI chart with these example values. The package pins the matching server
   digest for `serve`, bootstrap and the warmer. For a source checkout, set
   `image.repository` and `image.digest` explicitly. With a released chart:

   ```bash
   chart=oci://ghcr.io/borislitv/charts/git-rs
   values=/path/to/site-values.yaml
   helm upgrade --install git-prod "$chart" --version 0.1.17 -n git-prod -f "$values" \
     --wait --wait-for-jobs --timeout 25m
   ```

   One normal Job initializes empty source and cache schemas, registers the cache namespace and
   binds the dedicated worker login. There is no post-install hook waiting on a pod that itself
   needs migrations. From 0.1.15 or 0.1.16 with unchanged settings, upgrade readers and workers
   together and rewarm blame; the schemas and grants are unchanged.
   From 0.1.14 or earlier, drain old serving, maintenance and warming processes
   and run `git-rs migrate` with the new binary
   as source owner, even on layout 3. For an existing cache, also run
   `git-rs cache-migrate` as cache owner before upgrading Helm, even on layout 4
   with no change to cache policy. See [source upgrades](../../OPERATIONS.md#source-layout-3).

   With `repositoryWarmer.enabled`, **every new serving pod** runs `schema-ready` before
   `serve`, even after bootstrap has completed. Both PostgreSQL primaries must be reachable.
   The source must have the current serving and warming features; the cache layout, active namespace, owner, role
   and quota or persistent policy must match. A cache outage therefore blocks replacements
   and a full cold start. Avoid recycling serving pods during an outage. Their readiness
   probe checks the source primary and required source features, not cache availability
   or cached results. Keep a restored or rebuilt cache isolated from live consumers until
   it is initialized or migrated and `schema-ready` passes with the serving configuration.

   If bootstrap fails, inspect the Job and its pod logs and fix the cause first. The same
   pod template produces the same Job name. If the Job still exists with condition
   `Failed=True`, confirm the namespace and Helm release ownership. Set `job` to that failed
   Job's exact `<name>-init-<hash>` name, run the following command and repeat the Helm command
   above. Do not delete a running or successful Job.

   ```bash
   kubectl -n git-prod delete job "${job:?set the failed bootstrap Job name}" --cascade=foreground --wait=true
   ```
4. Create the actual repository and grant the configured Git principal at least read access
   through normal administration. With `rc.4` or later, use `repositoryWarmer.repository: /`
   for a single repository at the Smart HTTP origin root. `/` is an exact slug, not a wildcard.
   If using a separate warm RGW key, bind it to the UUID assigned at creation before publishing packs.
   Push normally. Watch `kubectl -n git-prod logs deploy/git-rs-warmer -c warmer`:
   1000 changes to a path do not qualify; 1001 do. No file slots or manual warm Jobs are needed.
   `repositoryWarmer.segmentEdges` bounds the history edges in one initial-warm window
   (default 256, range 1–16384). Use smaller windows if expensive historical revisions
   cannot fit within a quantum. All adjacent windows in a quantum share its 300-second
   deadline and admission. `initialLanes` (default 1, maximum 16) controls parallelism;
   `initialSegments` (default 2048, maximum 4096) counts windows **across** lanes per path.
   For example, 64 edges × 2048 windows covers at most 131,072 linear edges. `rangeMiB`
   (default 32, maximum 1024) sizes the separate immutable source cache.
   [Discovery, reuse, expiry and runtime test](../../docs/warm-reconcile-runtime.md#continuous-repository-discovery).

All signed manifests, bodies, maps and their chunks use cache PostgreSQL in this profile
(8 MiB per payload, not per response). The example sets `haCache.persistent: true`.
Completed results have no time limit or namespace row/byte quotas. For an existing
bounded namespace remove `namespaceBytes`, `namespaceRows` and `ttlSeconds`, then
run `git-rs cache-migrate` as cache owner with `GIT_RS_CACHE_PERSISTENT=1` before
bootstrap. Monitor free PostgreSQL storage; this setting does not resize volumes.
`maintenance.enabled` is an independent source-storage maintenance controller, not a blame worker.

#### Adaptive warming

For existing installations run `git-rs migrate` as source owner before the updated
bootstrap. Run `init-source` again for the selected binding to install the worker
grants. An example overlay on the repository HA profile:

```yaml
repositoryWarmer:
  adaptive: true
  replicas: 2
  segmentEdges: 64
  initialSegments: 4096
  resources:
    requests: {cpu: "2", memory: 4Gi}
    limits: {cpu: "8", memory: 16Gi}
```

Limits are **per replica**. Adaptive mode reads CPU and memory limits from the
Downward API instead of `initialLanes` and `rangeMiB`. Set both limits and at
least 4 GiB memory. PostgreSQL distributes distinct repositories across 1–32
workers sharing one binding. More replicas do not parallelize a single repository;
its worker runs adjacent history windows in parallel. See [sizing and recovery](../../docs/warm-reconcile-runtime.md#adaptive-repository-warming).

#### Discover all readable repositories

With a chart and worker supporting paged discovery, override `examples/repository-ha.yaml`:

```yaml
repositoryWarmer:
  repository: ""
  allReadable: true
  principal: alice
```

An explicit repository conflicts with `allReadable`. The bootstrap binds the worker to
`'*'` for that one Git principal. Existing Git permissions and source object permissions
must cover the intended repositories. Signed results remain principal-specific. On an
existing installation stop the old worker and run `git-rs migrate` with the new binary
as source owner before the bootstrap Job rebinds the login and grants the paged functions.
See [upgrade and scope](../../docs/warm-reconcile-runtime.md#continuous-repository-discovery).

#### Reuse application credentials

With `0.1.0-rc.5` or later, set `repositoryWarmer.useAppCredentials: true` (default `false`)
to use the same PostgreSQL and S3 Secret references as `serve`. With CNPG and an object bucket
claim this can use the generated `<source>-app`, `<cache>-app` and claim Secrets directly.
PostgreSQL still verifies the server certificate. The warmer has the application's source
database and bucket permissions; use this mode only when both workloads are equally trusted.
The configured repository and Git principal still limit what the warmer processes.

To enable this mode over `examples/repository-ha.yaml`, clear the separate warmer Secrets
and source role configuration. Clear `s3.credentialsSecret` to use the claim Secret:

```yaml
repositoryWarmer:
  useAppCredentials: true
  pgSecret: ""
  s3Secret: ""
s3:
  credentialsSecret: ""
pgClusters:
  git-source:
    spec:
      managed: {roles: []}
```

`repositoryWarmer.sourceRole` only applies to the dedicated login mode. The shared mode
changes the bootstrap Job name because its arguments change. Recreate the consuming pods
after a password or S3 key rotation if they take those values from Secret-backed environment variables.

#### Additional operator resources

`extraObjects` is an optional list of Kubernetes objects (default `[]`). The chart renders each
object literally, preserving expressions like `{{ .generated }}` for the operator that consumes
it. Supply `apiVersion`, `kind` and `metadata.name`; omit `metadata.namespace` for the release's
namespace, or set it explicitly for resources in another namespace. Operators and CRDs must
already be installed. Direct `Secret` and list wrapper objects are not accepted. Use only references
and non-secret configuration; do not put credential material in values.

### Durability is not failover proof

The default `ANY 1`/`required` waits for one standby and stalls writes if none are available.
It does not prove no-loss failover: if primary and the acknowledged standby disappear together,
promoting a lagging remaining standby can lose acknowledged data. CNPG v1.30.1 offers
experimental `cnpg.spec.postgresql.synchronous.failoverQuorum: true`; this chart leaves it
unset, not silently enabled. See the pinned upstream
[failover documentation](https://github.com/cloudnative-pg/cloudnative-pg/blob/v1.30.1/docs/src/failover.md#failover-quorum-quorum-based-failover).
Evaluate the feature explicitly with the installed operator: it prevents promotion without a
sufficient read/write quorum and may sacrifice availability. Do not use manual promotion to
bypass that check without a separate recovery decision. Neither render tests nor replica count
establish HA; test partitions, primary loss, fencing and recovery before a production claim.

## Authenticated HTTP and Gateway API

Authenticated HTTP is opt-in. `http.enabled: true` requires an existing `http.credentialsSecret`;
`http.credentialsKey` defaults to `credentials`. The Secret file contains one `PRINCIPAL TOKEN`
mapping per line. Tokens are 32–128 base64url characters; use independent high-entropy tokens
and keep the file out of values and version control. HTTP Basic uses the principal as username
and token as password. Authorization is checked on every request, not taken from identity headers.
The chart mounts the Secret read-only at `/etc/git-rs/http/credentials`. Kubernetes updates
the projected file, but `serve` loads it only at startup. After changing the Secret, restart
the serving Deployment and wait for the rollout to finish. Old replicas retain the previous
mapping until they stop. `http.port` defaults to 8080 and controls both Service and
backend listener; 8081 is reserved for health and metrics. HTTP does not disable SSH.

The internal `health` port also serves Prometheus metrics at `/metrics`; see
[metric semantics and scraping](../../docs/metrics.md). The chart does not expose
that port through its SSH/HTTP Service or HTTPRoute. The default SSH CPU limit is
one CPU, shared by all SSH connections, authentication helpers and bridge processes.
Tune backend and sidecar quotas together; idle quota cannot be borrowed between
containers. Raising this limit also raises the configured aggregate CPU ceiling.

`operationSeconds` defaults to 120 and accepts 1–3600 seconds. Committed repository holds cover
the remaining request budget plus a 30-second cleanup margin; a crashed long-running request
can delay exclusive maintenance until that hold expires. Health probes retain their independent
one-second lifetime. Align gateway timeouts with an explicitly increased request budget; pod
termination remains a crash-safe stop rather than graceful request draining. Per-object S3 and
PostgreSQL limits are documented in [operations](../../OPERATIONS.md).

`receiveProfile` defaults to `baseline-v1`. For an initial pack with more than 100,000
objects, use `large-bootstrap-v1` (RAM) or `multipart-bootstrap-v1` (stream directly
to a private S3 key) on an empty repository over Smart HTTP. This sets the
profile only on `serve`; it requires `http.enabled`, one CPU worker, zero waiters and at
most 64 MiB of source cache. Size the pod and the operation deadline for the import.
After the push, verify the refs and the pack's closure record, restore the original
values and wait for the serving rollout before ordinary writes. See the
[bootstrap protocol and resource bounds](../../docs/large-receive.md).

`cpu.concurrency`/`cpu.waiters` configure the shared receive/upload/blame/history
runtime: default one worker/no queue, maximum four total slots. Four transport
admissions are not four independent CPU pools. These values do not increase pod,
sidecar or dependency quotas. `packThreads`, `GIT_RS_PACK_THREADS` and the old serving
`scratch` values are rejected; serving uses bounded immutable ranges and RAM.

`haCache.serving` selects `large-v1`: set `cpu.concurrency: 1`, `cpu.waiters: 0`
and `resources.limits.memory`. The chart passes that limit in bytes to the backend.
With ordinary receive, the executor adds one push-only worker and validates that
the 4 GiB reader, 1 GiB push and both caches fit in 75% of the limit at startup.
Do not raise concurrency to enable parallel push. Bootstrap uses one shared slot.

`debugTimings: true` sets `GIT_RS_DEBUG_TIMINGS=1` only on the backend and rolls its pods. It is
disabled by default. The bounded lossy writer emits correlated fixed-field diagnostics; monitor
its dropped-record counter and keep enabled profiling trials separate from scored benchmarks.

`httpRoute.enabled` defaults to false. Enabling it requires HTTP, explicit nonempty `parentRefs`
and `hostnames`. Each parent must name the **HTTPS listener's `sectionName`** on an existing
`gateway.networking.k8s.io` Gateway managed by Istio (not a legacy Istio Gateway).
`parentRefs[].namespace` is optional; the Gateway must allow this route's namespace. The chart
creates only a v1 HTTPRoute, never a Gateway or TLS Secret. Optional string `annotations` and
Gateway API `timeouts.request`/`timeouts.backendRequest` pass through; configure timeouts for
large pushes. The rule explicitly sets `retry.attempts: 0`: omitting retry configuration inherits
automatic retries in Istio 1.31.3. Routing requires Gateway API **standard CRDs v1.7+** and a
controller supporting retry disabling (verified with Istio 1.31.3). **Do not add automatic POST
retries** at the Gateway, mesh or client, because a lost response can follow a committed push.

Terminate trusted HTTPS at the Gateway and provide a trusted, encrypted Istio-to-pod path
(for example sidecar injection with strict mTLS and appropriate authorization policy). The chart
does not install mesh security policy. Do not expose port 8080 through an external plaintext
listener or bypass TLS verification; Basic credentials are not encrypted by HTTP itself.
An isolated local fixture may use plaintext solely to test the authenticated backend contract,
not as a deployable external profile. Gateway attachment, `Accepted`/`ResolvedRefs` conditions,
TLS trust and real native Git through Istio require runtime verification; Helm rendering proves
none of them. The example uses reserved domains and must be configured before installation.

### Anonymous clone and fetch

`anonymousHttp.enabled` defaults to `false`. To allow unauthenticated Git reads
on a separate port, configure the same serving Deployment:

```yaml
service: {type: ClusterIP}
anonymousHttp: {enabled: true, port: 8082}
```

This adds a Service port named `http-anon`. It can coexist with SSH and Basic
or run alone. The chart's `httpRoute` always targets Basic. Configure a separate
HTTPS route to the anonymous port and restrict its network reachability before
granting [anonymous access](../../OPERATIONS.md#anonymous-http-listener). No
repository is public by default. Keep the Service internal; route only the desired
ports. `listenHost: "[::]"` selects IPv6 for HTTP, health and built-in OpenSSH.
In particular, the built-in SSH listener now follows `listenHost`; a separate
IPv4 listener is not implied by `[::]`. Use the default `0.0.0.0` for IPv4.

### Real Istio verification

On a Linux Docker host, prepare revision-bound production, runtime-fixture and
external oracle images, a prebuilt Linux Helm executable and public inputs with
`make istio-prepare`. Pull the dependencies listed by
`python3 -B tests/runtime_gate.py images --phase istio` outside measurement.
Run `make istio HELM=/path/to/helm RUNTIME_IMAGE=... RUNTIME_FIXTURE_IMAGE=... ORACLE_IMAGE=...`
inside the root-observed systemd unit described in
[runtime contracts](../../docs/runtime-contracts.md), with `RUNTIME_GATE_UNIT` and
`RUNTIME_GATE_SLICE` identifying that unit and its bounded slice. CI runs this same
phase with Helm 4.3.1. The supervisor owns a fresh immutable cluster identity,
aggregate resource limits, successful-exec tracing and independent crash cleanup.
Prepared charts/CRDs and the hash-bound Helm input are read-only; Git, curl,
OpenSSL, Python and PyYAML belong to the external oracle image. Private reports
remain after failure; the cluster is drained rather than kept running for debugging.

The test pins/checksums official Istio 1.31.3 distribution charts and Gateway API v1.7.0 standard
CRDs on k3s v1.37.2+k3s1. It imports prepared pilot/proxy images and binds their
actual config/manifest digests with pull policy `Never`. It supplies a platform-owned HTTPS Gateway, CA-signed certificate,
STRICT mTLS and gateway-principal authorization policy outside the application chart. It checks
current-generation Gateway `Accepted`/`Programmed` and HTTPRoute `Accepted`/`ResolvedRefs`,
then performs native Git push/clone and restart readback with strict CA/hostname verification and
Secret-backed HTTP Basic. Negative controls reject an untrusted CA, absent/wrong credentials,
spoofed identity headers and non-mesh plaintext traffic. Destination telemetry must show the
gateway principal and `mutual_tls`; actual Envoy route configuration must have no retry policy.
Historical checks used Helm 3.22.1; changed runtime/oracle images require fresh results.
This is an isolated routing/security integration check,
not a production deployment, load benchmark, CNPG failover or storage-retention proof.
The fixture sets `migration.podAnnotations.sidecar.istio.io/inject` to the string
`"false"` so a long-running injected proxy cannot keep the finite migration Job
alive. Its PostgreSQL connection still verifies TLS independently of the mesh.

### Breaking values migration

With `rc.4`, an install whose Helm release is named `git-rs` uses `git-rs` as the
resource name without an override. For an older installation using the inferred
`git-rs-git-rs` name, set `fullnameOverride: git-rs-git-rs` before upgrading to
keep the existing resource identities.

The previous `rookCeph` values API is removed and rejected. Migrate application claims to
`objectBucket` and set an explicit `s3.endpoint`. Storage platform resources must be managed
separately. Preserve existing claim identity with `objectBucket.name` and its bucket/class
settings; do not delete protected resources as part of upgrading. Defaults intentionally do not
invent a production endpoint, so even strict lint needs configured values, for example:

```sh
helm lint charts/git-rs --strict -f charts/git-rs/values-example.yaml
```

## SSH identity Secrets

Create host keys once per service identity, keep the private key outside version control, and
distribute the public host key/fingerprint through a trusted channel. For a generated local setup:

```sh
umask 077
mkdir -p .local/keys
ssh-keygen -t ed25519 -N '' -C git-rs-host -f .local/keys/ssh_host_ed25519_key
kubectl create namespace git-backend
kubectl -n git-backend create secret generic git-rs-ssh-host-keys \
  --from-file=ssh_host_ed25519_key=.local/keys/ssh_host_ed25519_key
```

The `git-rs-ssh-authorized-keys` Secret contains a **`principals`** file. Each noncomment line is
`PRINCIPAL KEY_TYPE BASE64_PUBLIC_KEY [COMMENT]`, for example using an existing public key:

```sh
{ printf 'alice '; cat "$HOME/.ssh/id_ed25519.pub"; } > .local/keys/principals
kubectl -n git-backend create secret generic git-rs-ssh-authorized-keys \
  --from-file=principals=.local/keys/principals
```

Use only public keys here. Principals contain ASCII letters, digits, `-_.@`, at most 128 bytes.
One key mapping to different principals is rejected. The helper produces `restrict` plus a fixed
forced command; clients cannot choose their principal. Interactive shells, forwarding, passwords
and PTYs are disabled. All clients use the OpenSSH login `git-rs`.

The backend runs as UID/GID 10001 with no capabilities and a read-only root filesystem. The SSH
listener uses root only for authentication/privilege separation, with `SETUID`, `SETGID` and
`SYS_CHROOT`. An unprivileged init container prepares the private socket directory; a
capability-free root init container copies the host key to a root-private RAM volume so `fsGroup`
does not make its live key group-readable. Account for this in namespace admission policy.

### Trusted SSH adapter

With `ssh.enabled: true`, leaving `ssh.adapter: {}` uses the built-in OpenSSH
configuration. Set `ssh.adapter.container` to replace it with an authentication
server you trust to assert **any** login. The built-in configuration, host-key
copy and key map are then omitted. For example, with a site-supplied image:

```yaml
ssh:
  enabled: true
  adapter:
    container:
      image: registry.example.invalid/git-ssh:1
      args: ["--listen=:2222", "--config=/config/server.yaml"]
      resources:
        requests: {cpu: 100m, memory: 64Mi}
        limits: {cpu: "1", memory: 128Mi}
      volumeMounts:
        - {name: adapter-settings, mountPath: /config, readOnly: true}
    volumes:
      - name: adapter-settings
        secret: {secretName: ssh-settings}
```

Pin trusted images by digest. Both `container` and optional `init` accept
`image`, `command`, `args`, `resources` and `volumeMounts`. Specify requests
and limits on each adapter process; `ssh.resources` applies only to built-in
OpenSSH. Use distinct
`adapter-` volumes backed by Secret, ConfigMap or size-limited emptyDir. Neither
inherits backend credentials. Both run as UID/GID 10001, without capabilities,
with a read-only root filesystem. Only the server gets the read-only bridge
mount; the server must listen on TCP 2222 for the Service and readiness probe.

Authenticate the key or certificate, map it to one stable user or service ID,
and reject unknown or ambiguous identities. Disable interactive sessions,
forwarding and arbitrary environment variables. Pass the original command as
`SSH_ORIGINAL_COMMAND`, optionally `GIT_PROTOCOL`, and connect session streams
to the matching `git-rs` binary included in your image. Execute directly:

```text
git-rs ssh --socket /run/git-rs/private/ssh.sock --principal ID
```

Never evaluate the requested command with a shell. The shared SSH username and
client-supplied fields cannot select `ID`. The private `git-rs-ssh-1` Unix socket
accepts trusted assertions; keep it private to the pod. Configure repository
roles through [backend administration](../../OPERATIONS.md#repository-administration).

## TLS PostgreSQL/S3 Secrets

CNPG normally creates `<cluster>-app` (password) and `<cluster>-ca` (`ca.crt`) Secrets. External
PostgreSQL requires explicit host/password/CA Secret names. The certificate SAN must match
`postgresql.host`; the backend always uses `verify-full` and targets a read-write primary.

For external services, create Secrets from files, then replace example endpoints in a local
values file with your own TLS service names:

```sh
kubectl -n git-backend create secret generic git-rs-postgresql \
  --from-file=password=/secure/postgresql-password
kubectl -n git-backend create secret generic git-rs-postgresql-ca \
  --from-file=ca.crt=/secure/postgresql-ca.crt
kubectl -n git-backend create secret generic git-rs-s3 \
  --from-file=AWS_ACCESS_KEY_ID=/secure/s3-access-key \
  --from-file=AWS_SECRET_ACCESS_KEY=/secure/s3-secret-key
kubectl -n git-backend create secret generic git-rs-s3-ca \
  --from-file=ca.crt=/secure/s3-ca.crt
cp charts/git-rs/values-external.example.yaml .local/values.yaml
```

The bucket example needs an existing HTTPS object endpoint and its CA Secret in the application
namespace. Its certificate must cover the configured `s3.endpoint`. A publicly trusted S3 endpoint
can omit `s3.caSecret`. Plain HTTP and certificate-verification bypasses are rejected.

Live pack buckets need read/write/list permissions; explicit maintenance additionally needs
bucket-versioning inspection and delete permissions. Physical cleanup supports only a bucket
that has never enabled versioning. Prevent independent lifecycle deletion of catalogued objects.

## Install and initialize

Edit `.local/values.yaml` for the selected profile and precreate the required Secrets/operators:

```sh
helm upgrade --install git-rs oci://ghcr.io/borislitv/charts/git-rs \
  --version 0.1.17 --namespace git-backend -f .local/values.yaml \
  --wait --wait-for-jobs --timeout 15m
kubectl -n git-backend exec deployment/git-rs -c backend -- \
  git-rs create team/project alice
```

With `migration.enabled=true` (default), Helm and GitOps apply a normal
`<name>-migrate-<hash>` Job alongside the workloads and CNPG Cluster. Keep these
resources in the same sync wave: the Job can wait for CNPG's app and CA Secrets,
and new serving and maintenance pods cannot become ready until the source primary
has the required schema features. Replicas never run migrations. Allow enough
time for provisioning in `migration.activeDeadlineSeconds` (default 600) and the
Helm timeout. Wait for Job completion and rollout before routing traffic.

Pin an immutable image. A change to the migration pod template, including the
image or PostgreSQL target, creates a new Job; an unchanged sync does not rerun
a completed one. If it fails, inspect the logs, fix the cause and remove only
the failed Job before retrying with the same template. After restoring a database,
run `git-rs migrate` explicitly before resuming clients.

From 0.1.15 or 0.1.16, upgrade readers and workers together and rewarm blame. No manual
migration is required with unchanged settings. From 0.1.14 or earlier,
[back up and drain old writers](../../OPERATIONS.md#source-layout-3) including
serving, maintenance and warming processes **before** applying the new release.
Readiness gates new pods, not old ones. Layout 3 alone is not sufficient:
the new image's `git-rs migrate` must refresh existing databases as schema owner.
If the application lacks owner privileges, migrate manually before rollout and
set `migration.enabled=false`. The repository warmer profile keeps this disabled:
its bootstrap Job handles empty databases, not upgrades of existing ones.

### Separate elected maintenance

Maintenance is disabled by default. First migrate with `maintenance.enabled=false`
and verify serving. Then apply the same image digest with `examples/maintenance.yaml`
and the configured platform values.

The separate two-replica `<fullname>-maintenance` Deployment uses the chart's
service account with token automount disabled. It receives the pod UID through
the Downward API and needs no Kubernetes API access, Lease or RBAC grants.
Remove obsolete `maintenance` keys `leaseName`, `leaseSeconds`, `renewGraceSeconds`,
`serviceAccount`, `tokenAudience` and `useApiServiceDns` from old values. After
stopping all old workers, check for a retained `<fullname>-source` Lease (or the
previous custom name) and remove it if no other controller uses it.

Only PostgreSQL's confirmed monotonic fence and DB-clock lease authorize source
mutations. Jobs have separate fresh tokens,
claim generations, bounded retry/dead-letter state and immutable result journals.
`git-rs cleanup REPO OWNER [--wait SECONDS]` enqueues a durable job; the serving
command never deletes objects or starts an unfenced worker. Compaction preserves
all catalog objects, including unreachable ones. Automatic reachability GC needs
an explicit retention/backup-root policy and otherwise dead-letters.

Both eligible standbys can be ready with an empty queue. `/leaderz` separately
reports locally confirmed authority. Loss/uncertainty cancels actual work;
shutdown drains it before releasing PostgreSQL ownership. Default
shutdown is 90 seconds with termination grace 110; validated lease/heartbeat
margins must not be reduced independently.

Maintenance scratch is explicit private ephemeral storage: default Memory 2 GiB,
or `maintenance.scratch.medium: ""` for node-backed storage, never a repository
PVC. Default worker resources (1 CPU/4 GiB memory/3 GiB ephemeral limit) and
512 MiB range cache are provisional. Qualify memory including tmpfs, overlapping
buffers, standby replicas and rollout surge; values do not prove a workload fits.
See [operations](../../OPERATIONS.md#elected-source-maintenance-and-schema-upgrade)
for environment controls, errors and upgrade/rollback ownership requirements.

Use a TCP load balancer for SSH or a controlled local port-forward for evaluation. Port 22 maps
to sidecar port 2222. Verify the server host key before using the shared account:

```sh
kubectl -n git-backend port-forward service/git-rs 2222:22
# In another terminal, after provisioning trusted known_hosts:
GIT_SSH_COMMAND='ssh -p 2222 -o StrictHostKeyChecking=yes' \
  git clone git-rs@127.0.0.1:team/project.git
```

The released chart uses its embedded runtime digest. An explicit `image.digest` takes
precedence. Setting only `image.tag` selects that tag for a non-HA installation;
an unpackaged source checkout defaults to `appVersion`. Use `listenHost: "[::]"`
to bind HTTP and kubelet probes on IPv6. `rollingUpdate` and `podLabels` configure
the serving Deployment without changing which pods the Service selects.
Changing host keys requires a controlled pod rollout because the init container makes a private
copy. Identity-map Secrets are read by the authorization helper on authentication; Secret projection
updates follow Kubernetes propagation delays. Rotate HTTP credentials with a serving rollout
because `serve` reads them once. Rotate database/S3 credentials with a controlled rollout
because they are process environment values.

See [operations and recovery](../../OPERATIONS.md)
for backup/truncation semantics, resource limits and unverified production properties.
