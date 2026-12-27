{{- define "ha.cacheEnv" -}}
{{- $c := .Values.haCache -}}
{{- $db := required "haCache.name must select a pgClusters entry" (get .Values.pgClusters $c.name) -}}
- {name: GIT_RS_CACHE_PGHOST, value: {{ printf "%s-rw" $c.name | quote }}}
- {name: GIT_RS_CACHE_PGPORT, value: "5432"}
- {name: GIT_RS_CACHE_PGDATABASE, value: {{ $db.database | quote }}}
- {name: GIT_RS_CACHE_PGUSER, value: {{ $db.username | quote }}}
- name: GIT_RS_CACHE_PGPASSWORD
  valueFrom: {secretKeyRef: {name: {{ $c.name }}-app, key: password}}
- {name: GIT_RS_CACHE_PGSSLMODE, value: verify-full}
- {name: GIT_RS_CACHE_PGTARGETSESSIONATTRS, value: read-write}
- {name: GIT_RS_CACHE_PGSSLROOTCERT, value: /etc/git-rs/cache-ca/ca.crt}
- {name: GIT_RS_CACHE_NAMESPACE, value: {{ $c.namespace | quote }}}
- {name: GIT_RS_CACHE_OWNER, value: {{ $c.owner | quote }}}
- {name: GIT_RS_CACHE_INLINE_BYTES, value: "8388608"}
- {name: GIT_RS_CACHE_MAX_PAYLOAD_BYTES, value: "8388608"}
- {name: GIT_RS_CACHE_MEMORY_BYTES, value: {{ default 402653184 $c.memoryBytes | int64 | quote }}}
{{- with $c.readSeconds }}
- {name: GIT_RS_CACHE_READ_SECONDS, value: {{ . | quote }}}
{{- end }}
{{- if $c.persistent }}
{{- if or (hasKey $c "namespaceBytes") (hasKey $c "namespaceRows") (hasKey $c "ttlSeconds") }}
{{- fail "haCache.persistent conflicts with namespaceBytes, namespaceRows or ttlSeconds" }}
{{- end }}
- {name: GIT_RS_CACHE_PERSISTENT, value: "1"}
{{- else }}
- {name: GIT_RS_CACHE_TTL_SECONDS, value: {{ default 3600 $c.ttlSeconds | int64 | quote }}}
- {name: GIT_RS_CACHE_NAMESPACE_BYTES, value: {{ default 1073741824 $c.namespaceBytes | int64 | quote }}}
- {name: GIT_RS_CACHE_NAMESPACE_ROWS, value: {{ default 10000 $c.namespaceRows | int64 | quote }}}
{{- end }}
{{- end -}}

{{- define "ha.cacheCA" -}}
- name: cache-ca
  secret:
    secretName: {{ .Values.haCache.name }}-ca
    items: [{key: ca.crt, path: ca.crt}]
{{- end -}}

{{- define "ha.signerInit" -}}
- name: prepare-signer
  image: {{ include "git-rs.image" . | quote }}
  imagePullPolicy: {{ .Values.image.pullPolicy }}
  command: [/bin/sh, -ec]
  args: ['test "$(wc -c < /seed/key)" -eq 32; install -m 0400 /seed/key /stage/key']
  securityContext:
    runAsNonRoot: true
    runAsUser: 10001
    runAsGroup: 10001
    allowPrivilegeEscalation: false
    readOnlyRootFilesystem: true
    capabilities: {drop: [ALL]}
  volumeMounts:
    - {name: signer-source, mountPath: /seed, readOnly: true}
    - {name: signer-file, mountPath: /stage}
{{- end -}}

{{- define "ha.signerVolumes" -}}
- name: signer-source
  secret:
    secretName: {{ .Values.haCache.signingSecret | quote }}
    defaultMode: 0440
    items: [{key: key, path: key}]
- name: signer-file
  emptyDir: {medium: Memory, sizeLimit: 1Mi}
{{- end -}}

{{- define "ha.signedEnv" -}}
{{ include "ha.cacheEnv" . }}
- {name: GIT_RS_BLAME_CHECKPOINT_KEY_FILE, value: /etc/git-rs/checkpoint.key}
- {name: GIT_RS_BLAME_RESOURCE_PROFILE, value: large-v1}
{{- end -}}

{{- define "ha.signedMounts" -}}
- {name: cache-ca, mountPath: /etc/git-rs/cache-ca, readOnly: true}
- {name: signer-file, mountPath: /etc/git-rs/checkpoint.key, subPath: key, readOnly: true}
{{- end -}}

{{- define "ha.sourceCA" -}}
- name: pg-ca
  secret:
    secretName: {{ include "git-rs.pgCASecret" . | toYaml }}
    items: [{key: {{ .Values.postgresql.serverCAKey | toYaml }}, path: ca.crt}]
{{- end -}}

{{- define "ha.restricted" -}}
runAsUser: 10001
runAsGroup: 10001
runAsNonRoot: true
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities: {drop: [ALL]}
{{- end -}}
