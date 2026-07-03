{{/*
Return the PgBouncerAurora CR name.
*/}}
{{- define "pgbouncer-aurora.name" -}}
{{- default .Release.Name .Values.global.pgbouncerAurora.name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Common labels for chart-owned resources.
*/}}
{{- define "pgbouncer-aurora.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | quote }}
app.kubernetes.io/name: pgbouncer-aurora
app.kubernetes.io/instance: {{ .Release.Name | quote }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service | quote }}
{{- end -}}

{{- define "pgbouncer-aurora.operatorAuthSecretName" -}}
{{- if .Values.operatorAuth.existingSecretName -}}
{{- .Values.operatorAuth.existingSecretName -}}
{{- else -}}
{{- default (printf "%s-db-auth" (include "pgbouncer-aurora.name" .)) .Values.operatorAuth.name -}}
{{- end -}}
{{- end -}}

{{- define "pgbouncer-aurora.userlistSecretName" -}}
{{- if .Values.userlist.existingSecretName -}}
{{- .Values.userlist.existingSecretName -}}
{{- else -}}
{{- default (printf "%s-userlist" (include "pgbouncer-aurora.name" .)) .Values.userlist.name -}}
{{- end -}}
{{- end -}}

{{- define "pgbouncer-aurora.secretModeCount" -}}
{{- $cfg := . -}}
{{- $count := 0 -}}
{{- if $cfg.create }}{{- $count = add $count 1 -}}{{- end -}}
{{- if $cfg.existingSecretName }}{{- $count = add $count 1 -}}{{- end -}}
{{- if $cfg.externalSecret.enabled }}{{- $count = add $count 1 -}}{{- end -}}
{{- $count -}}
{{- end -}}

{{- define "pgbouncer-aurora.validateSecretMode" -}}
{{- $name := .name -}}
{{- $count := include "pgbouncer-aurora.secretModeCount" .cfg | int -}}
{{- if ne $count 1 -}}
{{- fail (printf "%s must enable exactly one of create, existingSecretName, or externalSecret.enabled" $name) -}}
{{- end -}}
{{- end -}}

{{- define "pgbouncer-aurora.externalSecretKindRef" -}}
{{- printf "%s/ExternalSecret" . -}}
{{- end -}}

{{- define "pgbouncer-aurora.remoteRef" -}}
key: {{ required "externalSecret remoteRef.key is required" .key | quote }}
{{- with .property }}
property: {{ . | quote }}
{{- end }}
{{- end -}}

{{- define "pgbouncer-aurora.validateAll" -}}
{{- include "pgbouncer-aurora.validateSecretMode" (dict "name" "operatorAuth" "cfg" .Values.operatorAuth) -}}
{{- include "pgbouncer-aurora.validateSecretMode" (dict "name" "userlist" "cfg" .Values.userlist) -}}
{{- if and .Values.cr.create (not .Values.skipCRDCheck) (not (.Capabilities.APIVersions.Has "pgbouncer-aurora.io/v1alpha1/PgBouncerAurora")) -}}
{{- fail "PgBouncerAurora CRD is not visible to Helm. Install charts/pgbouncer-aurora-crds first, or set skipCRDCheck=true for helm template/GitOps dry-run flows." -}}
{{- end -}}
{{- $operatorES := .Values.operatorAuth.externalSecret -}}
{{- if and $operatorES.enabled (not .Values.skipCRDCheck) (not (.Capabilities.APIVersions.Has (include "pgbouncer-aurora.externalSecretKindRef" $operatorES.apiVersion))) -}}
{{- fail "ExternalSecret CRD is not visible to Helm for operatorAuth. Install external-secrets.io CRDs first, or set skipCRDCheck=true for helm template/GitOps dry-run flows." -}}
{{- end -}}
{{- $userlistES := .Values.userlist.externalSecret -}}
{{- if and $userlistES.enabled (not .Values.skipCRDCheck) (not (.Capabilities.APIVersions.Has (include "pgbouncer-aurora.externalSecretKindRef" $userlistES.apiVersion))) -}}
{{- fail "ExternalSecret CRD is not visible to Helm for userlist. Install external-secrets.io CRDs first, or set skipCRDCheck=true for helm template/GitOps dry-run flows." -}}
{{- end -}}
{{- if and .Values.cr.create (not .Values.pgbouncer.image) -}}
{{- fail "pgbouncer.image is required" -}}
{{- end -}}
{{- if and .Values.cr.create (not .Values.discovery.clusterName) -}}
{{- fail "discovery.clusterName is required" -}}
{{- end -}}
{{- if and .Values.cr.create (not .Values.discovery.domainName) -}}
{{- fail "discovery.domainName is required" -}}
{{- end -}}
{{- end -}}
