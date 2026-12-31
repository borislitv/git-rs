#!/usr/bin/env python3
"""Render/contract tests for the independent application Helm chart."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import tomllib
import urllib.request

import jsonschema
import yaml

ROOT = Path(__file__).resolve().parents[1]
CHART = ROOT / "charts/git-rs"
ENDPOINT = {"s3": {"endpoint": "https://objects.example.invalid"}}


def vendor_source_contract():
    """The vendor job must test the same immutable Gitoxide source as the application."""
    source = json.loads((ROOT / "docs/gitoxide-source.json").read_text())["source"]
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yaml").read_text())
    checkouts = [step["with"] for step in workflow["jobs"]["vendor"]["steps"]
                 if step.get("uses", "").split("@", 1)[0] == "actions/checkout"
                 and step.get("with", {}).get("path") == ".local/gitoxide"]
    assert len(checkouts) == 1, "vendor must have exactly one Gitoxide source checkout"
    checkout = checkouts[0]
    assert re.fullmatch(r"[0-9a-f]{40}", checkout.get("ref", "")), (
        "vendor Gitoxide checkout must use a full immutable revision", checkout.get("ref"))
    actual = {"git": "https://github.com/" + checkout.get("repository", ""),
              "rev": checkout["ref"]}
    assert actual == source, ("vendor Gitoxide checkout differs from application provenance",
                              {"expected": source, "actual": actual})


def render(helm, values=None, *, file=None, error=None, chart=CHART, release="contract"):
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "values.json"
        path.write_text(json.dumps(values or {}))
        base = Path(directory) / "base.json"
        base.write_text(json.dumps(ENDPOINT))
        command = [helm, "template", release, str(chart), "--namespace", "git-test",
                   "--kube-version", "1.37.0", "--values", str(base)]
        if file:
            command += ["--values", str(file)]
        result = subprocess.run(command + ["--values", str(path)], capture_output=True,
                                text=True, timeout=30)
    if error:
        # Helm 4 reports schema paths as JSON pointers; Helm 3 uses literal keys.
        diagnostic = result.stderr.replace("~1", "/").replace("~0", "~")
        assert result.returncode and error in diagnostic, (values, error, result.stderr)
        return []
    assert result.returncode == 0, result.stderr
    documents = [doc for doc in yaml.safe_load_all(result.stdout) if doc]
    assert not {"CephCluster", "CephObjectStore", "StorageClass"}.intersection(
        doc["kind"] for doc in documents)
    return documents


def resource(documents, kind, name=None):
    found = [doc for doc in documents if doc["kind"] == kind
             and (name is None or doc["metadata"]["name"] == name)]
    assert len(found) == 1, (kind, len(found))
    return found[0]


def access_contracts(helm, reject):
    image = "example.invalid/ssh-adapter@sha256:" + "a" * 64
    process = {"image": image, "volumeMounts": [{"name": "adapter-config", "mountPath": "/config",
                                                "readOnly": True}]}
    adapter = {"container": process, "init": dict(process, args=["check"]),
               "volumes": [{"name": "adapter-config", "configMap": {"name": "ssh-settings"}}]}
    public = {"anonymousHttp": {"enabled": True}}
    docs = render(helm, public | {"listenHost": "[::]", "ssh": {"adapter": adapter},
                                  "http": {"enabled": True, "credentialsSecret": "http-basic"}})
    spec = resource(docs, "Deployment")["spec"]["template"]["spec"]
    backend, ssh = spec["containers"]
    init = spec["initContainers"][-1]
    assert init["name"] == "ssh-adapter-init" and init["args"] == ["check"]
    assert ssh["name"] == "ssh" and ssh["ports"] == [{"name": "ssh", "containerPort": 2222}]
    assert not any(d["kind"] == "ConfigMap" for d in docs)
    assert not {"host-keys", "host-keys-source", "authorized-keys", "ssh-config"}.intersection(
        v["name"] for v in spec["volumes"])
    for item in (init, ssh):
        assert item["image"] == image and "env" not in item and "envFrom" not in item
        assert item["securityContext"] == backend["securityContext"]
    assert init["volumeMounts"] == process["volumeMounts"]
    assert ssh["volumeMounts"] == [{"name": "bridge", "mountPath": "/run/git-rs", "readOnly": True},
                                   *process["volumeMounts"]]
    assert not any(v["name"].startswith("adapter-") for v in backend["volumeMounts"])
    assert backend["args"][-2:] == ["--anonymous-http", "[::]:8082"]
    assert "[::]:8080" in backend["args"]
    assert [p["port"] for p in resource(docs, "Service")["spec"]["ports"]] == [22, 8080, 8082]
    docs = render(helm, public | {"ssh": {"enabled": False}})
    assert resource(docs, "Service")["spec"]["ports"] == [{"name": "http-anon", "port": 8082,
                                                         "targetPort": "http-anon"}]
    assert not any(doc["kind"] in ("ConfigMap", "HTTPRoute") for doc in docs)
    assert "ListenAddress ::" in resource(render(helm, {"listenHost": "[::]"}), "ConfigMap")["data"]["sshd_config"]
    for values, error in [
        ({"ssh": {"adapter": adapter, "enabled": False}}, "requires ssh.enabled"),
        ({"ssh": {"adapter": {"container": process}}}, "unknown ssh.adapter volume"),
        ({"ssh": {"adapter": dict(adapter, volumes=adapter["volumes"] * 2)}}, "duplicate ssh.adapter volume"),
        ({"ssh": {"adapter": {"container": {"image": image, "envFrom": []}}}}, "envFrom"),
        ({"ssh": {"adapter": {"container": {"image": image, "volumeMounts": [
            {"name": "http-credentials", "mountPath": "/credentials"}]}}}}, "volumeMounts"),
        (public | {"service": {"type": "LoadBalancer"}}, "requires ClusterIP"),
        (public | {"http": {"enabled": True, "credentialsSecret": "creds", "port": 8082}}, "collide"),
        (public | {"service": {"sshPort": 8082}}, "collide"),
        ({"anonymousHttp": {"enabled": True, "port": 8081}}, "collide"),
        ({"anonymousHttp": {"enabled": True, "port": 2222}}, "collide"),
    ]:
        reject(values, error=error)


def repository_ha_contracts(helm, reject):
    values = CHART / "examples/repository-ha.yaml"
    digest = "sha256:" + "1" * 64  # render-only: no network or image pulls
    profile = {"image": {"digest": digest}}
    docs = render(helm, profile, file=values)
    assert not any(doc["kind"] in {"CronJob", "Secret"} for doc in docs)
    assert {doc["metadata"]["name"] for doc in docs if doc["kind"] == "Cluster"} == {"git-source", "git-cache"}
    for name, owner in (("git-source", "git_rs"), ("git-cache", "git_rs_cache")):
        pg = resource(docs, "Cluster", name)["spec"]
        assert pg["bootstrap"]["initdb"] == {"database": owner, "owner": owner}
        assert pg["instances"] == 3 and pg["postgresql"]["synchronous"] == {
            "number": 1, "method": "any", "dataDurability": "required"}
        assert pg["affinity"]["podAntiAffinityType"] == "required"
        assert pg["resources"] == {"requests": {"cpu": "2", "memory": "4Gi"},
                                   "limits": {"cpu": "8", "memory": "16Gi"}}
    assert resource(docs, "Cluster", "git-source")["spec"]["managed"]["roles"][0] == {
        "name": "git_rs_warm", "login": True, "inherit": False, "ensure": "present",
        "passwordSecret": {"name": "git-warm-pg"}}
    assert resource(docs, "ScheduledBackup")["spec"]["cluster"]["name"] == "git-source"
    assert "plugins" not in resource(docs, "Cluster", "git-cache")["spec"]
    assert resource(docs, "ObjectBucketClaim")["metadata"]["name"] == "git-packs"
    svc = resource(docs, "Service")["spec"]
    assert svc["type"] == "ClusterIP" and svc["ports"] == [{"name": "http", "port": 8080, "targetPort": "http"}]
    selector = svc["selector"]
    assert selector["app.kubernetes.io/component"] == "serving"
    assert resource(docs, "PodDisruptionBudget")["spec"] == {"maxUnavailable": 1, "selector": {"matchLabels": selector}}
    assert resource(docs, "HTTPRoute")["spec"]["rules"][0]["backendRefs"] == [{"name": "git-rs", "port": 8080}]
    workloads = [d for d in docs if d["kind"] in {"Job", "Deployment"}]
    selected = [d["metadata"]["name"] for d in workloads if all(
        d["spec"]["template"]["metadata"].get("labels", {}).get(k) == v for k, v in selector.items())]
    assert selected == ["git-rs"]
    serving = resource(docs, "Deployment", "git-rs")["spec"]["template"]["spec"]["containers"][0]
    memory = next(item for item in serving["env"] if item["name"] == "GIT_RS_SERVING_MEMORY_LIMIT_BYTES")
    assert memory["valueFrom"]["resourceFieldRef"] == {"resource": "limits.memory", "divisor": "1"}
    serve = resource(docs, "Deployment", "git-rs")["spec"]
    worker = resource(docs, "Deployment", "git-rs-warmer")["spec"]
    assert serve["replicas"] == 3 and worker["replicas"] == 1 and worker["strategy"] == {"type": "Recreate"}
    assert serve["strategy"] == {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 0, "maxUnavailable": 1}}
    anti = serve["template"]["spec"]["affinity"]["podAntiAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]
    assert anti[0]["topologyKey"] == "kubernetes.io/hostname"
    assert len(workloads) == 3
    bootstrap = resource(docs, "Job")
    assert "helm.sh/hook" not in bootstrap["metadata"].get("annotations", {})
    init = bootstrap["spec"]["template"]["spec"]
    assert init["initContainers"][0]["args"] == ["init-source", "git_rs_warm", "team/project", "alice"]
    assert init["containers"][0]["args"] == ["init-cache"]
    assert serve["template"]["spec"]["initContainers"][0]["args"] == ["schema-ready"]
    for d in workloads:
        pod = d["spec"]["template"]["spec"]
        assert not pod["automountServiceAccountToken"]
        assert all(c["image"].endswith("@" + digest) for c in pod["initContainers"] + pod["containers"])
    for deployment, cmd, pg_secret, s3_secret in ((serve, "serve", "git-source-app", "git-source-s3"),
                                                  (worker, "warm-repository", "git-warm-pg", "git-warm-s3")):
        pod = deployment["template"]["spec"]
        container, = pod["containers"]
        assert container["args"][0] == cmd
        resources = container["resources"]
        for key, cpu, memory in (("requests", "4", "4Gi"), ("limits", "16", "16Gi")):
            assert resources[key]["cpu"] == cpu and resources[key]["memory"] == memory
        env = {e["name"]: e.get("value", e.get("valueFrom")) for e in container["env"]}
        assert env["PGHOST"] == "git-source-rw" and env["GIT_RS_CACHE_PGHOST"] == "git-cache-rw"
        assert env["PGPASSWORD"]["secretKeyRef"]["name"] == pg_secret
        assert env["GIT_RS_S3_ACCESS_KEY"]["secretKeyRef"]["name"] == s3_secret
        assert "GIT_RS_S3_ALLOW_IN_CLUSTER_HTTP" not in env
        assert env["GIT_RS_CACHE_PGPASSWORD"]["secretKeyRef"]["name"] == "git-cache-app"
        assert env["GIT_RS_CACHE_INLINE_BYTES"] == env["GIT_RS_CACHE_MAX_PAYLOAD_BYTES"] == "8388608"
        assert not any(k.startswith("GIT_RS_CACHE_S3_") for k in env)
        if cmd == "warm-repository":
            assert env["GIT_RS_WARM_MIN_COMMITS"] == "1000" and "--once" not in container["args"]
            assert env["GIT_RS_WARM_SEGMENT_EDGES"] == "256"
        else:
            assert "GIT_RS_WARM_SEGMENT_EDGES" not in env
        assert env["GIT_RS_CACHE_PERSISTENT"] == "1"
        assert not {"GIT_RS_CACHE_TTL_SECONDS", "GIT_RS_CACHE_NAMESPACE_BYTES", "GIT_RS_CACHE_NAMESPACE_ROWS"} & env.keys()
    # A YAML-looking release name, resource name and Secret fields must stay strings.
    scalars = render(helm, profile | {
        "fullnameOverride": "null", "maintenance": {"enabled": True}, "serviceAccount": {"name": "yes"},
        "monitoring": {"podMonitor": {"enabled": True}},
        "http": {"credentialsSecret": "no", "credentialsKey": "123"},
        "postgresql": {"passwordSecret": "off", "passwordKey": "456"},
    }, file=values, release="true")
    instance = "app.kubernetes.io/instance"
    assert resource(scalars, "PodMonitor")["metadata"]["name"] == "null"
    assert resource(scalars, "Service", "null")["spec"]["selector"][instance] == "true"
    assert resource(scalars, "HTTPRoute", "null")["spec"]["rules"][0]["backendRefs"][0]["name"] == "null"
    for name in ("null", "null-maintenance", "null-warmer"):
        deploy = resource(scalars, "Deployment", name)["spec"]
        assert deploy["selector"]["matchLabels"][instance] == deploy["template"]["metadata"]["labels"][instance] == "true"
    assert resource(scalars, "ServiceAccount")["metadata"]["name"] == "yes"
    assert resource(scalars, "Deployment", "null-maintenance")["spec"]["template"]["spec"]["serviceAccountName"] == "yes"
    pod = resource(scalars, "Deployment", "null")["spec"]["template"]["spec"]
    credentials = next(v["secret"] for v in pod["volumes"] if v["name"] == "http-credentials")
    assert credentials["secretName"] == "no" and credentials["items"][0]["key"] == "123"
    pg_env = resource(scalars, "Job")["spec"]["template"]["spec"]["initContainers"][0]["env"]
    assert next(e for e in pg_env if e["name"] == "PGPASSWORD")["valueFrom"]["secretKeyRef"] == {
        "name": "off", "key": "456"}
    principal = "A_.@-" + "x" * 123
    boundary = render(helm, profile | {"repositoryWarmer": {"principal": principal}}, file=values)
    assert resource(boundary, "Job")["spec"]["template"]["spec"]["initContainers"][0]["args"][-1] == principal
    reject(file=values, error="requires image.digest")
    # Argo/Helm consumers get a working HA install with only their site values.
    # The release-build digest, not a local tag, must reach every init and sidecar.
    with tempfile.TemporaryDirectory() as dist:
        subprocess.run(["bash", ROOT / "scripts/package-release-chart.sh", digest, dist],
                       env=dict(os.environ, HELM=helm), check=True)
        package, = Path(dist).glob("git-rs-*.tgz")
        no_route = {"httpRoute": {"enabled": False}, "listenHost": "[::]",
                    "pgClusters": {"git-source": {"backup": {"enabled": False}}},
                     "rollingUpdate": {"maxSurge": "25%", "maxUnavailable": 1},
                     "repositoryWarmer": {"segmentEdges": 32}}
        packaged = render(helm, no_route, file=values, chart=package)
        warmer, = resource(packaged, "Deployment", "git-rs-warmer")["spec"]["template"]["spec"]["containers"]
        assert {"name": "GIT_RS_WARM_SEGMENT_EDGES", "value": "32"} in warmer["env"]
        assert not any(d["kind"] in {"HTTPRoute", "ScheduledBackup", "ObjectStore"} for d in packaged)
        assert all("plugins" not in d["spec"] for d in packaged if d["kind"] == "Cluster")
        for d in packaged:
            if d["kind"] in {"Deployment", "Job"}:
                pod = d["spec"]["template"]["spec"]
                for c in pod["initContainers"] + pod["containers"]:
                    assert c["image"] == "ghcr.io/borislitv/git-rs@" + digest
        spec = resource(packaged, "Deployment", "git-rs")["spec"]
        assert "annotations" not in spec["template"]["metadata"]
        assert spec["strategy"]["rollingUpdate"] == no_route["rollingUpdate"]
        assert spec["template"]["metadata"]["labels"]["sidecar.istio.io/inject"] == "true"
        args = spec["template"]["spec"]["containers"][0]["args"]
        assert args[args.index("--http") + 1] == "[::]:8080"
        assert args[args.index("--health") + 1] == "[::]:8081"
        for receive_profile in ("large-bootstrap-v1", "multipart-bootstrap-v1"):
            initial = render(helm, no_route | {"receiveProfile": receive_profile}, file=values, chart=package)
            backend, = resource(initial, "Deployment", "git-rs")["spec"]["template"]["spec"]["containers"]
            backend["env"].remove({"name": "GIT_RS_RECEIVE_RESOURCE_PROFILE", "value": receive_profile})
            assert initial == packaged, "the import profile must change only the serving backend"
        endpoint = "http://objects.storage.svc.cluster.local:80"
        direct = render(helm, no_route | {"s3": {
            "endpoint": endpoint, "allowInClusterHttp": True, "caSecret": "", "credentialsSecret": "",
        }}, file=values, chart=package)
        for name, secret in (("git-rs", "git-packs"), ("git-rs-warmer", "git-warm-s3")):
            pod = resource(direct, "Deployment", name)["spec"]["template"]["spec"]
            env = {e["name"]: e.get("value", e.get("valueFrom")) for e in pod["containers"][0]["env"]}
            assert env["GIT_RS_S3_ENDPOINT"] == endpoint and env["GIT_RS_S3_ALLOW_IN_CLUSTER_HTTP"] == "1"
            assert env["GIT_RS_S3_BUCKET"]["configMapKeyRef"] == {"name": "git-packs", "key": "BUCKET_NAME"}
            assert env["GIT_RS_S3_ACCESS_KEY"]["secretKeyRef"]["name"] == secret
            assert "SSL_CERT_FILE" not in env and not any(v["name"] == "s3-ca" for v in pod["volumes"])
        root_values = no_route | {"fullnameOverride": "", "repositoryWarmer": {"repository": "/"}}
        root_docs = render(helm, root_values, file=values, chart=package, release="git-rs")
        assert resource(root_docs, "Service")["metadata"]["name"] == "git-rs"
        assert resource(root_docs, "Deployment", "git-rs")["metadata"]["name"] == "git-rs"
        assert sorted(d["metadata"]["name"] for d in root_docs if d["kind"] == "Cluster") == [
            "git-cache", "git-source"]
        init, = resource(root_docs, "Job")["spec"]["template"]["spec"]["initContainers"]
        assert init["args"] == ["init-source", "git_rs_warm", "/", "alice"]
        discovery = {"allReadable": True, "repository": "", "segmentEdges": 64, "initialSegments": 4096,
                     "initialLanes": 4, "rangeMiB": 128}
        fleet = render(helm, root_values | {"repositoryWarmer": discovery}, file=values, chart=package,
                       release="git-rs")
        job = resource(fleet, "Job")
        assert job["metadata"]["name"] != resource(root_docs, "Job")["metadata"]["name"]
        init, = job["spec"]["template"]["spec"]["initContainers"]
        assert init["args"] == ["init-source", "git_rs_warm", "*", "alice"]
        warmer, = resource(fleet, "Deployment", "git-rs-warmer")["spec"]["template"]["spec"]["containers"]
        env = {e["name"]: e.get("value") for e in warmer["env"]}
        assert [env["GIT_RS_WARM_" + suffix] for suffix in
                ("MIN_COMMITS", "SEGMENT_EDGES", "INITIAL_SEGMENTS", "INITIAL_LANES", "INITIAL_RANGE_MIB")] == [
                    "1000", "64", "4096", "4", "128"]
        autosized = discovery | {"adaptive": True, "replicas": 2, "initialSegments": 65536,
                                 "resources": {"limits": {"cpu": "32", "memory": "64Gi"}}}
        low = autosized | {"resources": {"limits": {"cpu": "1", "memory": "3Gi"}}}
        reject(root_values | {"repositoryWarmer": low}, file=values, chart=package, release="git-rs",
               error="adaptive warming requires at least 4 GiB")
        scaled = render(helm, root_values | {"repositoryWarmer": autosized}, file=values, chart=package,
                        release="git-rs")
        deployment = resource(scaled, "Deployment", "git-rs-warmer")["spec"]
        assert deployment["replicas"] == 2
        worker, = deployment["template"]["spec"]["containers"]
        assert worker["resources"]["limits"]["memory"] == "64Gi"
        assert next(e["value"] for e in worker["env"] if e["name"] == "GIT_RS_WARM_INITIAL_SEGMENTS") == "65536"
        sizes = {e["name"]: e.get("valueFrom", {}).get("resourceFieldRef") for e in worker["env"]}
        for name, res, unit in [("MEMORY_LIMIT_BYTES", "limits.memory", "1"), ("CPU_LIMIT_MILLI", "limits.cpu", "1m")]:
            assert sizes["GIT_RS_WARM_" + name] == {"containerName": "warmer", "resource": res, "divisor": unit}
        assert not {"GIT_RS_WARM_INITIAL_LANES", "GIT_RS_WARM_INITIAL_RANGE_MIB"} & sizes.keys()
        assert resource(scaled, "Job") == job
        assert resource(scaled, "Deployment", "git-rs") == resource(fleet, "Deployment", "git-rs")
        graph = root_values | {
            "repositoryWarmer": {"adaptive": True, "repository": "/", "graphSeconds": 604800, "graphLanes": 32,
                                 "jobSeconds": 240, "graphPublishSeconds": 3600,
                                 "resources": {"limits": {"memory": "24Gi"}}},
            "capacityLimits": {"blame_output_bytes": 2147483648},
            "haCache": {"memoryBytes": 3221225472, "readSeconds": 120},
        }
        large = render(helm, graph, file=values, chart=package, release="git-rs")
        for name in ("git-rs", "git-rs-warmer"):
            target = resource(large, "Deployment", name)["spec"]["template"]["spec"]["containers"][0]
            bindings = {e["name"]: e.get("value") for e in target["env"]}
            assert bindings["GIT_RS_CACHE_MEMORY_BYTES"] == "3221225472"
            assert bindings["GIT_RS_CACHE_READ_SECONDS"] == "120"
            assert json.loads(bindings["GIT_RS_CAPACITY_LIMITS"])["blame_output_bytes"] == 2147483648
            if name == "git-rs-warmer":
                assert bindings["GIT_RS_WARM_GRAPH_SECONDS"] == "604800"
                assert bindings["GIT_RS_WARM_GRAPH_LANES"] == "32"
                assert bindings["GIT_RS_WARM_JOB_SECONDS"] == "240"
                assert bindings["GIT_RS_WARM_GRAPH_PUBLISH_SECONDS"] == "3600"
            else:
                assert "GIT_RS_WARM_GRAPH_SECONDS" not in bindings
                assert "GIT_RS_WARM_GRAPH_PUBLISH_SECONDS" not in bindings
        for seconds in (1, 3601):
            reject(graph | {"repositoryWarmer": graph["repositoryWarmer"] | {"graphPublishSeconds": seconds}},
                   file=values, chart=package, release="git-rs", error="graphPublishSeconds")
        for seconds in (1, 604801):
            reject(graph | {"repositoryWarmer": graph["repositoryWarmer"] | {"graphSeconds": seconds}},
                   file=values, chart=package, release="git-rs", error="graphSeconds")
        reject(graph | {"repositoryWarmer": graph["repositoryWarmer"] | {"resources": {"limits": {"memory": "16Gi"}}}},
               file=values, chart=package, release="git-rs", error="sufficient haCache.memoryBytes")
        reject(graph | {"operationSeconds": 300}, file=values, chart=package, release="git-rs",
               error="haCache.readSeconds")
        reject(graph | {"haCache": {"memoryBytes": 2147483648, "readSeconds": 120}},
               file=values, chart=package, release="git-rs", error="sufficient haCache.memoryBytes")
        bounded = graph | {"repositoryWarmer": root_values["repositoryWarmer"]}
        for quota in ({"namespaceBytes": 2147483648}, {"namespaceBytes": 4294967296, "namespaceRows": 3000}):
            reject(bounded | {"haCache": graph["haCache"] | {"persistent": False} | quota},
                   file=values, chart=package, release="git-rs", error="requires quota")
        reject(graph | {"repositoryWarmer": autosized | {"graphSeconds": 3600}},
               file=values, chart=package, release="git-rs", error="single-repository")
        reject(root_values | {"repositoryWarmer": discovery | {"replicas": 2}}, file=values,
               chart=package, release="git-rs", error="multiple repository warmers require adaptive mode")
        reject({"repositoryWarmer": {"allReadable": True}}, file=values, chart=package,
               error="allReadable requires an empty repository")
        generated = {"apiVersion": "external-secrets.io/v1", "kind": "ExternalSecret",
                     "metadata": {"name": "external-credentials"}, "spec": {
                         "target": {"template": {"data": {"key": "{{ .generated }}"}}}}}
        shared_values = root_values | {
            "pgClusters": {"git-source": {"backup": {"enabled": False}, "spec": {"managed": {"roles": []}}}},
            "s3": {"credentialsSecret": ""},
            "repositoryWarmer": {"repository": "/", "useAppCredentials": True, "pgSecret": "", "s3Secret": ""},
            "extraObjects": [generated],
        }
        shared = render(helm, shared_values, file=values, chart=package, release="git-rs")
        assert resource(shared, "ExternalSecret") == generated
        assert not any(d["kind"] in {"Secret", "DatabaseRole", "CephObjectStoreUser"} for d in shared)
        assert resource(shared, "Cluster", "git-source")["spec"]["managed"]["roles"] == []
        new_bootstrap = resource(shared, "Job")
        assert new_bootstrap["metadata"]["name"] != resource(root_docs, "Job")["metadata"]["name"]
        source_init, = new_bootstrap["spec"]["template"]["spec"]["initContainers"]
        assert source_init["args"] == ["init-source", "--use-app-credentials", "/", "alice"]
        for name in ("git-rs", "git-rs-warmer"):
            pod = resource(shared, "Deployment", name)["spec"]["template"]["spec"]
            env = {e["name"]: e.get("value", e.get("valueFrom")) for e in pod["containers"][0]["env"]}
            assert env["PGUSER"] == "git_rs" and env["PGSSLMODE"] == "verify-full"
            assert env["PGPASSWORD"]["secretKeyRef"] == {"name": "git-source-app", "key": "password"}
            assert env["GIT_RS_CACHE_PGPASSWORD"]["secretKeyRef"] == {"name": "git-cache-app", "key": "password"}
            assert env["GIT_RS_S3_ACCESS_KEY"]["secretKeyRef"] == {"name": "git-packs", "key": "AWS_ACCESS_KEY_ID"}
            assert env["GIT_RS_S3_SECRET_KEY"]["secretKeyRef"] == {"name": "git-packs", "key": "AWS_SECRET_ACCESS_KEY"}
            assert not ({"PGSSLCERT", "PGSSLKEY"} & env.keys())
        for secret in ("pgSecret", "s3Secret"):
            auth = shared_values["repositoryWarmer"] | {secret: "unexpected-secret"}
            reject(shared_values | {"repositoryWarmer": auth}, file=values, chart=package,
                   error="useAppCredentials cannot be combined with pgSecret or s3Secret")
        for kind in ("Secret", "List", "SecretList"):
            reject({"extraObjects": [{"apiVersion": "v1", "kind": kind, "metadata": {"name": "invalid"}}]},
                   error="extraObjects")
        reject({"image": {"tag": "other"}}, file=values, chart=package,
               error="requires image.digest")
    for override, message in (({"migration": {"enabled": True}}, "migration.enabled=false"),
                              ({"cpu": {"concurrency": 2}}, "large-v1 serving requires cpu.concurrency=1"),
                              ({"cpu": {"waiters": 1}}, "large-v1 serving requires cpu.concurrency=1"),
                              ({"resources": {"limits": {"memory": None}}}, "large-v1 serving requires resources.limits.memory"),
                              ({"haCache": {"namespaceBytes": 8388608}}, "haCache.persistent conflicts"),
                              ({"haCache": {"ttlSeconds": 1}}, "haCache.persistent conflicts"),
                              ({"haCache": {"namespaceRows": 16}}, "haCache.persistent conflicts"),
                              ({"repositoryWarmer": {"principal": ""}}, "set repositoryWarmer.principal"),
                              ({"repositoryWarmer": {"principal": "Alice Smith"}}, "principal"),
                              ({"repositoryWarmer": {"principal": principal + "x"}}, "principal"),
                              ({"repositoryWarmer": {"pgSecret": "git-source-app"}}, "read-only source credentials"),
                              ({"cnpg": {"backup": {"enabled": True}}}, "cnpg.backup requires"),
                              ({"repositoryWarmer": {"repository": "/team"}}, "repository")):
        reject(profile | override, file=values, error=message)
    return docs


def monitoring_contracts(helm, reject):
    defaults = render(helm)
    assert not any(doc["kind"] == "PodMonitor" or
                   doc["metadata"]["name"].endswith("-dashboard") for doc in defaults)
    config = {"enabled": True, "labels": {"team": "platform"}, "annotations": {"folder": "Git"}}
    values = {"grafana": {"dashboards": dict(config, namespace="monitoring")},
              "monitoring": {"podMonitor": config},
              "maintenance": {"enabled": True}}
    docs = render(helm, values)
    assert resource(docs, "Service") == resource(defaults, "Service")
    monitor = resource(docs, "PodMonitor")
    assert monitor["metadata"]["namespace"] == "git-test"
    selector = monitor["spec"]["selector"]
    assert selector["matchLabels"] == {"app.kubernetes.io/instance": "contract"}
    assert selector["matchExpressions"] == [{"key": "app.kubernetes.io/component", "operator": "In",
                                             "values": ["serving", "maintenance"]}]
    endpoint, = monitor["spec"]["podMetricsEndpoints"]
    assert (endpoint["port"], endpoint["path"], endpoint["scheme"]) == ("health", "/metrics", "http")
    namespace, release, component = endpoint["relabelings"]
    assert namespace == {"targetLabel": "git_rs_namespace", "replacement": "git-test"}
    assert release == {"targetLabel": "git_rs_release", "replacement": "contract"}
    assert component == {"targetLabel": "git_rs_component",
                         "sourceLabels": ["__meta_kubernetes_pod_label_app_kubernetes_io_component"]}
    for name in ("contract-git-rs", "contract-git-rs-maintenance"):
        pod = resource(docs, "Deployment", name)["spec"]["template"]
        container = pod["spec"]["containers"][0]
        assert {"name": "health", "containerPort": 8081} in container["ports"]

    def dashboard(resources):
        cm, = [d for d in resources if d["kind"] == "ConfigMap" and d["metadata"]["name"].endswith("-dashboard")]
        assert cm["metadata"]["labels"]["grafana_dashboard"] == "1"
        (key, data), = cm["data"].items()
        board = json.loads(data)
        assert key == board["uid"] + ".json" and len(board["uid"]) <= 40
        return cm, board

    cm, board = dashboard(docs)
    assert cm["metadata"]["namespace"] == "monitoring"
    for obj in (cm, monitor):
        assert obj["metadata"]["labels"]["team"] == "platform"
        assert obj["metadata"]["annotations"] == {"folder": "Git"}
    assert len({p["id"] for p in board["panels"]}) == len(board["panels"]) >= 10
    queries = [target["expr"] for panel in board["panels"] for target in panel["targets"]]
    assert all('git_rs_namespace="git-test",git_rs_release="contract"' in q for q in queries)
    assert any("git_rs_maintenance_leader{" in q for q in queries)
    assert any("git_rs_request_duration_seconds_bucket{" in q for q in queries)
    other = render(helm, {"grafana": {"dashboards": {"enabled": True}}}, release="another")
    other_cm, other_board = dashboard(other)
    assert other_cm["metadata"]["namespace"] == "git-test" and other_board["uid"] != board["uid"]
    assert not any(obj["kind"] == "PodMonitor" for obj in other)
    reject({"grafana": {"dashboards": {"namespace": "invalid/ns"}}}, error="namespace")
    reject({"monitoring": {"podMonitor": {"labels": {"bad": 1}}}}, error="labels")


def maintenance_contracts(helm):
    documents = render(helm, {"maintenance": {"enabled": True}})
    serving = resource(documents, "Deployment", "contract-git-rs")
    worker = resource(documents, "Deployment", "contract-git-rs-maintenance")
    service = resource(documents, "Service")["spec"]["selector"]
    serving_pod = serving["spec"]["template"]
    worker_pod = worker["spec"]["template"]
    assert all(serving_pod["metadata"]["labels"].get(key) == value for key, value in service.items())
    assert not all(worker_pod["metadata"]["labels"].get(key) == value for key, value in service.items())
    assert not all(worker_pod["metadata"]["labels"].get(key) == value
                   for key, value in serving["spec"]["selector"]["matchLabels"].items())
    assert worker["spec"]["replicas"] == 2
    pod = worker_pod["spec"]
    assert pod["serviceAccountName"] == resource(documents, "ServiceAccount")["metadata"]["name"]
    assert pod["automountServiceAccountToken"] is False
    assert pod["terminationGracePeriodSeconds"] == 110
    assert pod["securityContext"]["runAsUser"] == 10001
    backend = pod["containers"][0]
    assert len(pod["containers"]) == 1
    assert backend["image"] == serving_pod["spec"]["containers"][0]["image"]
    assert backend["args"] == ["maintenance", "--scratch", "/scratch/private", "--health", "0.0.0.0:8081"]
    ipv6 = render(helm, {"maintenance": {"enabled": True}, "listenHost": "[::]"})
    for name in ("contract-git-rs", "contract-git-rs-maintenance"):
        container = resource(ipv6, "Deployment", name)["spec"]["template"]["spec"]["containers"][0]
        assert container["args"][container["args"].index("--health") + 1] == "[::]:8081"
        for probe in ("startupProbe", "livenessProbe", "readinessProbe"):
            assert container[probe]["httpGet"]["port"] == "health"
    assert backend["securityContext"]["readOnlyRootFilesystem"]
    assert backend["securityContext"]["capabilities"]["drop"] == ["ALL"]
    assert backend["readinessProbe"]["httpGet"]["path"] == "/readyz"
    env = {item["name"]: item for item in backend["env"]}
    assert env["GIT_RS_POD_UID"]["valueFrom"]["fieldRef"]["fieldPath"] == "metadata.uid"
    assert "KUBERNETES_SERVICE_HOST" not in env
    assert {key for key in env if key.startswith("GIT_RS_LEADER_")} == {
        "GIT_RS_LEADER_PG_FENCE_LEASE_SECONDS", "GIT_RS_LEADER_PG_FENCE_HEARTBEAT_SECONDS",
        "GIT_RS_LEADER_EXPIRY_SAFETY_SECONDS"}
    assert env["GIT_RS_MAINTENANCE_CONCURRENCY"]["value"] == "1"
    assert env["GIT_RS_MAINTENANCE_SHUTDOWN_SECONDS"]["value"] == "90"
    assert env["PGTARGETSESSIONATTRS"]["value"] == "read-write"
    volumes = {volume["name"]: volume for volume in pod["volumes"]}
    assert volumes["scratch"]["emptyDir"] == {"medium": "Memory", "sizeLimit": "2Gi"}
    assert not any("persistentVolumeClaim" in volume for volume in pod["volumes"])
    assert not any("projected" in volume for volume in pod["volumes"])
    assert not any(m["mountPath"].startswith("/var/run/secrets/kubernetes.io/") for m in backend["volumeMounts"])
    assert not any(doc["kind"] in {"Lease", "Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding", "Secret"}
                   for doc in documents)
    configured = render(helm, {"serviceAccount": {"create": False, "name": "existing"},
        "maintenance": {"enabled": True, "pgFenceLeaseSeconds": 28, "heartbeatSeconds": 6,
                        "expirySafetySeconds": 3, "jobLeaseSeconds": 25,
                        "scratch": {"medium": "", "sizeLimit": "3Gi"}}})
    configured_pod = resource(configured, "Deployment", "contract-git-rs-maintenance")["spec"]["template"]["spec"]
    assert configured_pod["serviceAccountName"] == "existing"
    assert not any(doc["kind"] == "ServiceAccount" for doc in configured)
    volumes = {volume["name"]: volume for volume in configured_pod["volumes"]}
    assert volumes["scratch"]["emptyDir"] == {"sizeLimit": "3Gi"}
    env = {item["name"]: item.get("value") for item in configured_pod["containers"][0]["env"]}
    assert env["GIT_RS_LEADER_PG_FENCE_LEASE_SECONDS"] == "28"
    assert env["GIT_RS_LEADER_PG_FENCE_HEARTBEAT_SECONDS"] == "6"
    assert env["GIT_RS_LEADER_EXPIRY_SAFETY_SECONDS"] == "3"
    assert env["GIT_RS_MAINTENANCE_JOB_LEASE_SECONDS"] == "25"


def validate_operator_schemas(profiles):
    # Explicit opt-in network contract test against pinned public operator CRDs.
    sources = [
        "https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/v1.30.1/config/crd/bases/postgresql.cnpg.io_clusters.yaml",
        "https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/v1.30.1/config/crd/bases/postgresql.cnpg.io_scheduledbackups.yaml",
        "https://raw.githubusercontent.com/cloudnative-pg/plugin-barman-cloud/v0.15.1/config/crd/bases/barmancloud.cnpg.io_objectstores.yaml",
        "https://raw.githubusercontent.com/rook/rook/v1.21.1/deploy/examples/crds.yaml",
        "https://raw.githubusercontent.com/kubernetes-sigs/gateway-api/v1.7.0/config/crd/standard/gateway.networking.k8s.io_httproutes.yaml",
    ]
    schemas = {}
    for url in sources:
        with urllib.request.urlopen(url, timeout=30) as response:
            for crd in yaml.safe_load_all(response.read()):
                if not crd or crd.get("kind") != "CustomResourceDefinition":
                    continue
                spec = crd["spec"]
                for version in spec["versions"]:
                    if version.get("served") is True:
                        schemas[(spec["group"] + "/" + version["name"], spec["names"]["kind"])] = version["schema"]["openAPIV3Schema"]
    validate_operator_documents(profiles, schemas)


def validate_operator_documents(profiles, schemas):
    required = {"Cluster", "ScheduledBackup", "ObjectStore", "ObjectBucketClaim", "HTTPRoute"}
    checked = set()
    for documents in profiles:
        for doc in documents:
            key = (doc["apiVersion"], doc["kind"])
            if doc["kind"] in required:
                assert key in schemas, ("no served operator schema", key, doc["metadata"]["name"])
            if key in schemas:
                jsonschema.Draft4Validator(schemas[key]).validate(doc)
                checked.add(doc["kind"])
    assert required <= checked, checked
    print("Operator CRD schemas passed: " + ", ".join(sorted(checked)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--helm", default="helm")
    parser.add_argument("--operator-schemas", action="store_true",
                        help="validate rendered resources against pinned public CNPG/Barman/OBC/Gateway CRDs")
    args = parser.parse_args()
    vendor_source_contract()
    subprocess.run([args.helm, "lint", str(CHART), "--strict", "--values",
                    str(CHART / "values-example.yaml")], check=True, timeout=30)
    metadata = yaml.safe_load((CHART / "Chart.yaml").read_text())
    assert metadata.get("dependencies", []) == []
    assert not (CHART / "charts").exists()
    assert metadata["version"] == metadata["appVersion"]
    manifest = tomllib.loads((ROOT / "Cargo.toml").read_text())
    lock = tomllib.loads((ROOT / "Cargo.lock").read_text())
    assert metadata["appVersion"] == manifest["package"]["version"]
    application = next(package for package in lock["package"]
                       if package["name"] == manifest["package"]["name"])
    assert application["version"] == metadata["appVersion"]
    defaults = render(args.helm)
    deployment = resource(defaults, "Deployment")
    pod = deployment["spec"]["template"]["spec"]
    backend = next(c for c in pod["containers"] if c["name"] == "backend")
    env = {item["name"]: item for item in backend["env"]}
    assert env["GIT_RS_CACHE_BYTES"]["value"] == "67108864", env["GIT_RS_CACHE_BYTES"]
    assert "GIT_RS_RECEIVE_RESOURCE_PROFILE" not in env
    assert "GIT_RS_PACK_THREADS" not in env
    assert env["GIT_RS_BLAME_CONCURRENCY"]["value"] == "1"
    assert env["GIT_RS_BLAME_WAITERS"]["value"] == "0"
    assert env["PGSSLMODE"]["value"] == "verify-full"
    assert "GIT_RS_DEBUG_TIMINGS" not in env
    assert env["PGTARGETSESSIONATTRS"]["value"] == "read-write"
    assert env["PGHOST"]["value"] == "contract-git-rs-pg-rw"
    assert "valueFrom" in env["GIT_RS_S3_BUCKET"]
    assert "valueFrom" in env["GIT_RS_S3_SECRET_KEY"]
    assert env["GIT_RS_S3_ENDPOINT"]["value"] == "https://objects.example.invalid"
    assert env["GIT_RS_S3_BUCKET"]["valueFrom"]["configMapKeyRef"] == {
        "name": "contract-git-rs-packs", "key": "BUCKET_NAME"}
    assert env["GIT_RS_S3_ACCESS_KEY"]["valueFrom"]["secretKeyRef"] == {
        "name": "contract-git-rs-packs", "key": "AWS_ACCESS_KEY_ID"}
    assert env["GIT_RS_S3_SECRET_KEY"]["valueFrom"]["secretKeyRef"]["key"] == "AWS_SECRET_ACCESS_KEY"
    assert "--http" not in backend["args"]
    assert "--anonymous-http" not in backend["args"]
    assert not any(doc["kind"] == "HTTPRoute" for doc in defaults)
    assert not pod["automountServiceAccountToken"]
    assert backend["securityContext"]["runAsNonRoot"]
    assert backend["securityContext"]["readOnlyRootFilesystem"]
    assert not any("persistentVolumeClaim" in volume for volume in pod["volumes"])
    assert resource(defaults, "Service")["spec"]["selector"] == {
        **deployment["spec"]["selector"]["matchLabels"], "app.kubernetes.io/component": "serving"}
    assert "--scratch" not in backend["args"]
    assert not any(volume["name"] == "scratch" for volume in pod["volumes"])
    assert not any(doc["kind"] in {"Lease", "Role", "RoleBinding"} for doc in defaults)
    assert not any(item["name"].startswith("GIT_RS_LEADER_") for item in backend["env"])
    pg = resource(defaults, "Cluster")
    assert pg["spec"]["bootstrap"]["initdb"] == {"database": "git_rs", "owner": "git_rs"}
    assert pg["spec"]["postgresql"]["synchronous"] == {"method": "any", "number": 1, "dataDurability": "required"}
    assert pg["metadata"]["annotations"]["helm.sh/resource-policy"] == "keep"
    assert resource(defaults, "ObjectBucketClaim")["metadata"]["annotations"]["helm.sh/resource-policy"] == "keep"
    assert resource(defaults, "ObjectBucketClaim")["metadata"]["annotations"]["argocd.argoproj.io/sync-options"] == "Prune=false,Delete=false"
    assert resource(defaults, "ObjectBucketClaim")["metadata"]["namespace"] == "git-test"
    no_argo = render(args.helm, {"objectBucket": {"annotations": {"argocd.argoproj.io/sync-options": None}}})
    assert resource(no_argo, "ObjectBucketClaim")["metadata"]["annotations"] == {"helm.sh/resource-policy": "keep"}
    for limit in ("maxSurge", "maxUnavailable"):
        partial = render(args.helm, {"rollingUpdate": {limit: 0}})
        assert resource(partial, "Deployment")["spec"]["strategy"]["rollingUpdate"] == {limit: 0}
    assert "AuthorizedKeysFile none" in resource(defaults, "ConfigMap")["data"]["sshd_config"]
    assert "AuthorizedKeysCommandUser git-rs" in resource(defaults, "ConfigMap")["data"]["sshd_config"]
    migration = resource(defaults, "Job")
    assert not {"helm.sh/hook", "argocd.argoproj.io/hook"} & migration["metadata"].get("annotations", {}).keys()
    job_name = migration["metadata"]["name"]
    assert re.fullmatch(r"contract-git-rs-migrate-[0-9a-f]{12}", job_name)
    assert resource(no_argo, "Job") == migration, "unrelated changes must not repeat migrations"
    assert backend["readinessProbe"]["httpGet"]["path"] == "/readyz"
    migration_pod = migration["spec"]["template"]["spec"]
    assert not migration_pod["automountServiceAccountToken"]
    migrate, = migration_pod["containers"]
    assert migrate["args"] == ["migrate"] and migrate["image"] == backend["image"]
    assert migrate["env"] == [v for v in backend["env"] if v["name"].startswith("PG")]
    assert migrate["volumeMounts"] == [{"name": "pg-ca", "mountPath": "/etc/git-rs/pg-ca", "readOnly": True}]
    assert migration_pod["volumes"] == [v for v in pod["volumes"] if v["name"] == "pg-ca"]
    annotated = resource(render(args.helm, {"migration": {"podAnnotations": {"sidecar.istio.io/inject": "false"}}}), "Job")
    assert annotated["spec"]["template"]["metadata"]["annotations"] == {"sidecar.istio.io/inject": "false"}
    assert annotated["metadata"]["name"] != job_name, "cannot patch an immutable Job template"
    upgraded = render(args.helm, {"image": {"digest": "sha256:" + "f" * 64}})
    upgrade_job = resource(upgraded, "Job")
    assert upgrade_job["metadata"]["name"] != job_name
    assert upgrade_job["spec"]["template"]["spec"]["containers"][0]["image"].endswith("@sha256:" + "f" * 64)
    assert backend["image"] == f"ghcr.io/borislitv/git-rs:{manifest['package']['version']}"
    assert pg["spec"]["imageName"].endswith("@sha256:605c6e45e733ce0e908505e9ac3c441637d6794d330ec0e9d8d6f631b6918b1e")

    external_file = CHART / "values-external.example.yaml"
    external = render(args.helm, file=external_file)
    assert not any(doc["kind"] in {"Cluster", "ObjectBucketClaim", "CephObjectStore",
                                  "StorageClass", "ObjectStore"} for doc in external)
    pod = resource(external, "Deployment")["spec"]["template"]["spec"]
    env = {item["name"]: item for item in pod["containers"][0]["env"]}
    assert env["PGHOST"]["value"] == "postgres.example.invalid"
    external_job = resource(external, "Job")
    assert external_job["metadata"]["name"] != job_name
    assert external_job["spec"]["template"]["spec"]["containers"][0]["env"] == [
        v for v in pod["containers"][0]["env"] if v["name"].startswith("PG")]
    assert env["GIT_RS_S3_BUCKET"]["value"] == "git-rs-packs"
    assert env["GIT_RS_S3_ACCESS_KEY"]["valueFrom"]["secretKeyRef"]["name"] == "git-rs-s3"
    assert next(v for v in pod["volumes"] if v["name"] == "pg-ca")["secret"]["secretName"] == "git-rs-postgresql-ca"

    routed = render(args.helm, file=CHART / "values-example.yaml")
    claim = resource(routed, "ObjectBucketClaim")
    assert claim["spec"] == {"storageClassName": "ceph-bucket", "generateBucketName": "contract-git-rs-packs"}
    route = resource(routed, "HTTPRoute")
    assert route["apiVersion"] == "gateway.networking.k8s.io/v1"
    assert route["spec"]["parentRefs"] == [{"name": "public-gateway", "namespace": "ingress", "sectionName": "https"}]
    assert route["spec"]["hostnames"] == ["git.example.invalid"]
    rule = route["spec"]["rules"][0]
    assert rule["backendRefs"] == [{"name": "contract-git-rs", "port": 8080}]
    assert rule["timeouts"] == {"request": "300s", "backendRequest": "300s"}
    assert rule["retry"] == {"attempts": 0} and "filters" not in rule
    pod = resource(routed, "Deployment")["spec"]["template"]["spec"]
    assert pod["containers"][0]["args"][-4:] == ["--http", "0.0.0.0:8080", "--http-credentials", "/etc/git-rs/http/credentials"]
    assert {"name": "http-credentials", "mountPath": "/etc/git-rs/http", "readOnly": True} in pod["containers"][0]["volumeMounts"]
    assert next(v for v in pod["volumes"] if v["name"] == "http-credentials")["secret"] == {
        "secretName": "git-rs-http", "defaultMode": 0o440, "items": [{"key": "credentials", "path": "credentials"}]}
    assert {"name": "http", "port": 8080, "targetPort": "http"} in resource(routed, "Service")["spec"]["ports"]
    http_only = render(args.helm, {"ssh": {"enabled": False}, "http": {
        "enabled": True, "credentialsSecret": "existing-http", "credentialsKey": "tokens", "port": 9000}})
    assert resource(http_only, "Service")["spec"]["ports"] == [{"name": "http", "port": 9000, "targetPort": "http"}]
    pod = resource(http_only, "Deployment")["spec"]["template"]["spec"]
    assert "0.0.0.0:9000" in pod["containers"][0]["args"]
    assert {"name": "http", "containerPort": 9000} in pod["containers"][0]["ports"]
    assert next(v for v in pod["volumes"] if v["name"] == "http-credentials")["secret"]["items"] == [{"key": "tokens", "path": "credentials"}]
    http_on_ssh_port = render(args.helm, {"ssh": {"enabled": False}, "http": {
        "enabled": True, "credentialsSecret": "existing-http", "port": 2222}})
    assert resource(http_on_ssh_port, "Service")["spec"]["ports"] == [
        {"name": "http", "port": 2222, "targetPort": "http"}]

    customized = render(args.helm, {
        "fullnameOverride": "isolated", "cacheBytes": 0, "debugTimings": True, "cpu": {"concurrency": 4, "waiters": 0},
        "image": {"repository": "example.invalid/git-rs", "digest": "sha256:" + "a" * 64},
        "cnpg": {"name": "metadata-db"},
        "objectBucket": {"name": "packs-claim", "bucketName": "unique-packs", "storageClassName": "retained-buckets", "additionalConfig": {"maxObjects": "1000"}},
        "serviceAccount": {"create": False, "name": "existing"},
        "ssh": {"enabled": False}, "migration": {"enabled": False},
    })
    pod = resource(customized, "Deployment")["spec"]["template"]["spec"]
    assert resource(customized, "Deployment")["metadata"]["name"] == "isolated"
    assert pod["serviceAccountName"] == "existing"
    assert len(pod["containers"]) == 1
    assert pod["containers"][0]["image"] == "example.invalid/git-rs@sha256:" + "a" * 64
    assert not any(doc["kind"] in {"Service", "ConfigMap", "ServiceAccount", "Job"} for doc in customized)
    assert resource(customized, "ObjectBucketClaim")["spec"]["bucketName"] == "unique-packs"
    assert resource(customized, "ObjectBucketClaim")["spec"]["additionalConfig"] == {"maxObjects": "1000"}
    assert resource(customized, "ObjectBucketClaim")["spec"]["storageClassName"] == "retained-buckets"
    env = {item["name"]: item for item in pod["containers"][0]["env"]}
    assert env["GIT_RS_CACHE_BYTES"]["value"] == "0"
    assert "GIT_RS_PACK_THREADS" not in env
    assert env["GIT_RS_BLAME_CONCURRENCY"]["value"] == "4"
    assert env["GIT_RS_DEBUG_TIMINGS"]["value"] == "1"
    assert env["PGHOST"]["value"] == "metadata-db-rw"
    assert env["GIT_RS_S3_BUCKET"]["valueFrom"]["configMapKeyRef"]["name"] == "packs-claim"

    long_operations = render(args.helm, {"operationSeconds": 3600})
    pod = resource(long_operations, "Deployment")["spec"]["template"]["spec"]
    backend = next(container for container in pod["containers"] if container["name"] == "backend")
    env = {item["name"]: item for item in backend["env"]}
    assert env["GIT_RS_OPERATION_SECONDS"]["value"] == "3600"

    backup = {"enabled": True, "spec": {"configuration": {
        "destinationPath": "s3://git-rs-backup/metadata", "s3Credentials": {
            "accessKeyId": {"name": "backup-creds", "key": "access"},
            "secretAccessKey": {"name": "backup-creds", "key": "secret"}}}}}
    backed_up = render(args.helm, {"cnpg": {"backup": backup}})
    assert resource(backed_up, "ObjectStore")["spec"] == backup["spec"]
    pg = resource(backed_up, "Cluster")
    plugin = pg["spec"]["plugins"][0]
    assert plugin["name"] == "barman-cloud.cloudnative-pg.io" and plugin["isWALArchiver"]
    assert plugin["parameters"]["barmanObjectName"] == resource(backed_up, "ObjectStore")["metadata"]["name"]
    scheduled = resource(backed_up, "ScheduledBackup")["spec"]
    assert scheduled["method"] == "plugin" and scheduled["cluster"]["name"] == pg["metadata"]["name"]

    rejected = 0

    def reject(values=None, *, error, **options):
        nonlocal rejected
        render(args.helm, values, error=error, **options)
        rejected += 1

    access_contracts(args.helm, reject)
    monitoring_contracts(args.helm, reject)
    maintenance_contracts(args.helm)
    repository_ha = repository_ha_contracts(args.helm, reject)

    bootstrap = {"receiveProfile": "large-bootstrap-v1", "http": {"enabled": True, "credentialsSecret": "creds"}}
    invalid = [
        ({"cacheByte": 1}, "cacheByte"),
        ({"receiveProfile": "unknown"}, "receiveProfile"),
        ({"repositoryWarmer": {"segmentEdges": 0}}, "segmentEdges"),
        ({"repositoryWarmer": {"segmentEdges": 16385}}, "segmentEdges"),
        ({"repositoryWarmer": {"initialSegments": 4097}}, "initialSegments"),
        ({"repositoryWarmer": {"initialLanes": 0}}, "initialLanes"),
        ({"repositoryWarmer": {"rangeMiB": 1025}}, "rangeMiB"),
        ({"receiveProfile": "large-bootstrap-v1"}, "large-bootstrap-v1 requires"),
        ({"receiveProfile": "multipart-bootstrap-v1"}, "multipart-bootstrap-v1 requires"),
        (bootstrap | {"cacheBytes": 67108865}, "large-bootstrap-v1 requires"),
        (bootstrap | {"cpu": {"concurrency": 2}}, "large-bootstrap-v1 requires"),
        (bootstrap | {"cpu": {"waiters": 1}}, "large-bootstrap-v1 requires"),
        ({"replicaCount": 0}, "replicaCount"),
        ({"rollingUpdate": {"maxSurge": 0, "maxUnavailable": 0}}, "rollingUpdate"),
        ({"rollingUpdate": {"maxSurge": "0%", "maxUnavailable": 0}}, "rollingUpdate"),
        ({"rollingUpdate": {"maxSurge": 0, "maxUnavailable": "0%"}}, "rollingUpdate"),
        ({"rollingUpdate": {"maxSurge": "0%", "maxUnavailable": "0%"}}, "rollingUpdate"),
        ({"operationSeconds": 0}, "operationSeconds"),
        ({"operationSeconds": 3601}, "operationSeconds"),
        ({"capacityLimits": {"bootstrap_objects": 4000000}}, "worst-case index_bytes"),
        ({"capacityLimits": {"upload_job_bytes": 2147483648}}, "large-v1 serving"),
        ({"capacityLimits": {"object_bytes": 536870912}}, "exceeds decode_bytes"),
        ({"capacityLimits": {"pack_objects": 64000001}}, "pack_objects"),
        ({"capacityLimits": {"blame_output_bytes": 2147483649}}, "blame_output_bytes"),
        ({"capacityLimits": {"blame_output_bytes": 536870912}}, "large-v1 serving"),
        ({"repositoryWarmer": {"jobSeconds": 301}}, "jobSeconds"),
        ({"repositoryWarmer": {"graphLanes": 33}}, "graphLanes"),
        ({"repositoryWarmer": {"graphLanes": 2}}, "requires graphSeconds"),
        ({"repositoryWarmer": {"graphPublishSeconds": 1800}}, "requires graphSeconds"),
        ({"packThreads": 0}, "packThreads"),
        ({"packThreads": 5}, "packThreads"),
        ({"packThreads": "auto"}, "packThreads"),
        ({"cpu": {"concurrency": 0}}, "concurrency"),
        ({"cpu": {"concurrency": 5}}, "concurrency"),
        ({"cpu": {"concurrency": 2, "waiters": 3}}, "at most four"),
        ({"maintenance": {"enabled": True, "expirySafetySeconds": 5}}, "PG/job leases"),
        ({"maintenance": {"enabled": True, "pgFenceLeaseSeconds": 17}}, "PG/job leases"),
        ({"maintenance": {"enabled": True, "jobLeaseSeconds": 17}}, "PG/job leases"),
        ({"maintenance": {"enabled": True, "terminationGracePeriodSeconds": 95}}, "terminationGracePeriodSeconds"),
        ({"maintenance": {"sourceConcurrency": 2}}, "sourceConcurrency"),
        ({"maintenance": {"leaseName": "source"}}, "leaseName"),
        ({"maintenance": {"leaseSeconds": 30}}, "leaseSeconds"),
        ({"maintenance": {"renewGraceSeconds": 15}}, "renewGraceSeconds"),
        ({"maintenance": {"serviceAccount": {"name": "worker"}}}, "serviceAccount"),
        ({"maintenance": {"tokenAudience": "api"}}, "tokenAudience"),
        ({"maintenance": {"useApiServiceDns": True}}, "useApiServiceDns"),
        ({"maintenance": {"scratch": {"medium": "PersistentVolume"}}}, "medium"),
        ({"maintenance": {"scanBudgetMillis": 1001}}, "scanBudgetMillis"),
        ({"debugTimings": "true"}, "debugTimings"),
        ({"migration": {"podAnnotations": {"sidecar.istio.io/inject": False}}}, "sidecar.istio.io/inject"),
        ({"image": {"digest": "sha256:bad"}}, "digest"),
        ({"s3": {"endpoint": "http://s3.example.invalid"}}, "endpoint"),
        ({"s3": {"endpoint": "http://objects.storage.svc.cluster.local"}}, "s3.endpoint"),
        ({"s3": {"endpoint": "http://s3.example.invalid", "allowInClusterHttp": True}}, "endpoint"),
        ({"s3": {"allowInClusterHttp": True}}, "s3.allowInClusterHttp"),
        ({"s3": {"endpoint": "http://obj.store.svc.cluster.local:65536", "allowInClusterHttp": True}},
         "s3.endpoint"),
        ({"s3": {"endpoint": "http://obj.store.svc.cluster.local", "allowInClusterHttp": True,
                 "caSecret": "unused"}}, "s3.caSecret"),
        ({"cnpg": {"enabled": False}}, "postgresql.host is required"),
        ({"s3": {"endpoint": ""}}, "s3.endpoint is required"),
        ({"objectBucket": {"enabled": False}}, "s3.bucket is required"),
        ({"objectBucket": {"enabled": False}, "s3": {"bucket": "packs"}}, "s3.credentialsSecret is required"),
        ({"rookCeph": {}}, "rookCeph"),
        ({"objectBucket": {"storageClassName": ""}}, "storageClassName"),
        ({"objectBucket": {"additionalConfig": {"maxObjects": 1000}}}, "maxObjects"),
        ({"http": {"enabled": True}}, "http.credentialsSecret is required"),
        ({"http": {"enabled": True, "credentialsSecret": "creds", "port": 8081}}, "collide"),
        ({"http": {"enabled": True, "credentialsSecret": "creds", "port": 2222}}, "collide"),
        ({"http": {"enabled": True, "credentialsSecret": "creds"}, "service": {"sshPort": 8080}}, "collide"),
        ({"http": {"port": 80}}, "port"),
        ({"http": {"credentialsKey": ""}}, "credentialsKey"),
        ({"httpRoute": {"enabled": True}}, "httpRoute requires http.enabled"),
        ({"http": {"enabled": True, "credentialsSecret": "creds"}, "httpRoute": {"enabled": True}}, "httpRoute.parentRefs is required"),
        ({"http": {"enabled": True, "credentialsSecret": "creds"}, "httpRoute": {"enabled": True, "parentRefs": [{"name": "gateway", "sectionName": "https"}]}}, "httpRoute.hostnames is required"),
        ({"httpRoute": {"parentRefs": [{"name": "gateway"}]}}, "sectionName"),
        ({"httpRoute": {"parentRefs": [{"name": "gateway", "sectionName": "https", "group": "networking.istio.io"}]}}, "group"),
        ({"httpRoute": {"timeouts": {"request": "infinite"}}}, "request"),
        ({"httpRoute": {"retries": 3}}, "retries"),
        ({"cnpg": {"spec": {"bootstrap": {"initdb": {"database": "other", "owner": "git_rs"}}}}}, "must match"),
        ({"cnpg": {"backup": {"enabled": True}}}, "requires a Barman ObjectStore"),
        ({"cnpg": {"enabled": False, "backup": backup}}, "cnpg.backup requires"),
        ({"cnpg": {"backup": backup, "spec": {"plugins": [{"name": "other", "isWALArchiver": True}]}}}, "another WAL archiver"),
    ]
    for values, message in invalid:
        reject(values, error=message)
    print(f"Helm contracts passed: defaults, external, OBC, HTTP, Gateway, Barman, maintenance, repository HA, access; {rejected} invalid profiles rejected")
    if args.operator_schemas:
        validate_operator_schemas([defaults, routed, backed_up, repository_ha])


if __name__ == "__main__":
    main()
