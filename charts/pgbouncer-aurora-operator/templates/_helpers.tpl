{{/*
Expand the chart name.
*/}}
{{- define "pgbouncer-aurora-operator.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "pgbouncer-aurora-operator.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Create chart label.
*/}}
{{- define "pgbouncer-aurora-operator.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Common labels.
*/}}
{{- define "pgbouncer-aurora-operator.labels" -}}
helm.sh/chart: {{ include "pgbouncer-aurora-operator.chart" . }}
{{ include "pgbouncer-aurora-operator.selectorLabels" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/*
Selector labels.
*/}}
{{- define "pgbouncer-aurora-operator.selectorLabels" -}}
app.kubernetes.io/name: {{ include "pgbouncer-aurora-operator.name" . }}
{{- end -}}

{{/*
ServiceAccount name.
*/}}
{{- define "pgbouncer-aurora-operator.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "pgbouncer-aurora-operator.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/*
Namespace watched by this operator.
*/}}
{{- define "pgbouncer-aurora-operator.watchNamespace" -}}
{{- default .Release.Namespace .Values.watch.namespace -}}
{{- end -}}

{{/*
Resource names watched by this operator. The instance chart can leave
operator.watch.names empty and rely on the shared release name default.
*/}}
{{- define "pgbouncer-aurora-operator.watchNames" -}}
{{- if .Values.watch.names -}}
{{- .Values.watch.names -}}
{{- else if .Values.global.pgbouncerAurora.name -}}
{{- .Values.global.pgbouncerAurora.name -}}
{{- else -}}
{{- .Release.Name -}}
{{- end -}}
{{- end -}}

{{/*
Leader election Lease name. Defaults to the release-scoped fullname so multiple
operator releases in the same namespace do not share one Lease.
*/}}
{{- define "pgbouncer-aurora-operator.leaderElectionId" -}}
{{- default (include "pgbouncer-aurora-operator.fullname" .) .Values.leaderElectionId | trunc 63 | trimSuffix "-" -}}
{{- end -}}
