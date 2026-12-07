{{- define "git-rs.fullname" -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- $fullname := ternary .Release.Name (printf "%s-%s" .Release.Name $name) (eq .Release.Name $name) -}}
{{- default $fullname .Values.fullnameOverride | trunc 48 | trimSuffix "-" -}}
{{- end -}}

{{- define "git-rs.selectorLabels" -}}
app.kubernetes.io/name: git-rs
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "git-rs.labels" -}}
{{ include "git-rs.selectorLabels" . }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "git-rs.imageDigest" -}}
{{- if .Values.image.digest -}}
{{ .Values.image.digest }}
{{- else if not .Values.image.tag -}}
{{ .Files.Get "release-image.digest" | trim }}
{{- end -}}
{{- end -}}

{{- define "git-rs.image" -}}
{{- with include "git-rs.imageDigest" . -}}
{{ printf "%s@%s" $.Values.image.repository . }}
{{- else -}}
{{ printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end -}}
{{- end -}}

{{- define "git-rs.maintenanceSelectorLabels" -}}
app.kubernetes.io/name: git-rs-maintenance
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: maintenance
{{- end -}}

{{- define "git-rs.maintenanceLabels" -}}
{{ include "git-rs.maintenanceSelectorLabels" . }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "git-rs.maintenanceServiceAccount" -}}
{{- if .Values.maintenance.serviceAccount.create -}}
{{- default (printf "%s-maintenance" (include "git-rs.fullname" .)) .Values.maintenance.serviceAccount.name -}}
{{- else -}}
{{- required "maintenance.serviceAccount.name is required when create=false" .Values.maintenance.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "git-rs.maintenanceLease" -}}
{{- default (printf "%s-source" (include "git-rs.fullname" .)) .Values.maintenance.leaseName -}}
{{- end -}}

{{- define "git-rs.serviceAccount" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "git-rs.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}
{{- define "git-rs.defaultPgEnabled" -}}
{{- if and .Values.cnpg.enabled (empty .Values.pgClusters) -}}true{{- end -}}
{{- end -}}
{{- define "git-rs.pgName" -}}
{{- default (printf "%s-pg" (include "git-rs.fullname" .)) .Values.cnpg.name -}}
{{- end -}}
{{- define "git-rs.bucketClaim" -}}
{{- default (printf "%s-packs" (include "git-rs.fullname" .)) .Values.objectBucket.name -}}
{{- end -}}
{{- define "git-rs.pgPasswordSecret" -}}
{{- if include "git-rs.defaultPgEnabled" . -}}
{{ default (printf "%s-app" (include "git-rs.pgName" .)) .Values.postgresql.passwordSecret }}
{{- else -}}
{{ required "postgresql.passwordSecret is required for external PostgreSQL" .Values.postgresql.passwordSecret }}
{{- end -}}
{{- end -}}
{{- define "git-rs.pgCASecret" -}}
{{- if include "git-rs.defaultPgEnabled" . -}}
{{ default (printf "%s-ca" (include "git-rs.pgName" .)) .Values.postgresql.serverCASecret }}
{{- else -}}
{{ required "postgresql.serverCASecret is required for external PostgreSQL" .Values.postgresql.serverCASecret }}
{{- end -}}
{{- end -}}

{{- define "git-rs.pgEnv" -}}
- name: PGHOST
  {{- if include "git-rs.defaultPgEnabled" . }}
  value: {{ default (printf "%s-rw" (include "git-rs.pgName" .)) .Values.postgresql.host | quote }}
  {{- else }}
  value: {{ required "postgresql.host is required for external PostgreSQL" .Values.postgresql.host | quote }}
  {{- end }}
- name: PGPORT
  value: {{ .Values.postgresql.port | quote }}
- name: PGDATABASE
  value: {{ .Values.postgresql.database | quote }}
- name: PGUSER
  value: {{ .Values.postgresql.username | quote }}
{{- if .pgClientCertSecret }}
- {name: PGSSLCERT, value: /etc/git-rs/source-client/tls.crt}
- {name: PGSSLKEY, value: /etc/git-rs/source-client/tls.key}
{{- else }}
- name: PGPASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ include "git-rs.pgPasswordSecret" . }}
      key: {{ .Values.postgresql.passwordKey }}
{{- end }}
- name: PGSSLMODE
  value: verify-full
- name: PGTARGETSESSIONATTRS
  value: read-write
- name: PGSSLROOTCERT
  value: /etc/git-rs/pg-ca/ca.crt
{{- end -}}

{{- define "git-rs.s3Env" -}}
- name: GIT_RS_S3_ENDPOINT
  value: {{ required "s3.endpoint is required" .Values.s3.endpoint | quote }}
{{- if .Values.s3.allowInClusterHttp }}
- name: GIT_RS_S3_ALLOW_IN_CLUSTER_HTTP
  value: "1"
{{- end }}
- name: GIT_RS_S3_REGION
  value: {{ .Values.s3.region | quote }}
- name: GIT_RS_S3_BUCKET
  {{- if .Values.objectBucket.enabled }}
  valueFrom:
    configMapKeyRef:
      name: {{ include "git-rs.bucketClaim" . }}
      key: BUCKET_NAME
  {{- else }}
  value: {{ required "s3.bucket is required without a bucket claim" .Values.s3.bucket | quote }}
  {{- end }}
{{- $credentials := .Values.s3.credentialsSecret -}}
{{- if and (not $credentials) .Values.objectBucket.enabled -}}
{{- $credentials = include "git-rs.bucketClaim" . -}}
{{- end }}
- name: GIT_RS_S3_ACCESS_KEY
  valueFrom:
    secretKeyRef:
      name: {{ required "s3.credentialsSecret is required without a bucket claim" $credentials }}
      key: {{ .Values.s3.accessKeyKey }}
- name: GIT_RS_S3_SECRET_KEY
  valueFrom:
    secretKeyRef:
      name: {{ $credentials }}
      key: {{ .Values.s3.secretKeyKey }}
{{- if .Values.s3.caSecret }}
- name: SSL_CERT_FILE
  value: /etc/git-rs/s3-ca/ca.crt
{{- end }}
{{- end -}}
