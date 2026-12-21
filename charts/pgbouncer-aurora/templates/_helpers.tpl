{{- define "pgbouncer-aurora.name" -}}
{{- default .Release.Name .Values.name }}
{{- end }}

{{- /*
No app.kubernetes.io/name here: the operator selects the objects it owns by
app.kubernetes.io/name=pgbouncer-aurora, and nothing this chart renders is one of them.
*/ -}}
{{- define "pgbouncer-aurora.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
app.kubernetes.io/part-of: pgbouncer-aurora
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "pgbouncer-aurora.managerSecretName" -}}
{{- default (printf "%s-manager" (include "pgbouncer-aurora.name" .)) .Values.secrets.manager.name }}
{{- end }}

{{- define "pgbouncer-aurora.userSecretName" -}}
{{- default (printf "%s-user" (include "pgbouncer-aurora.name" .)) .Values.secrets.user.name }}
{{- end }}

{{- /* ExternalSecret metadata and store, shared by both Secrets. Argument: (list $ "<secret name>"). */ -}}
{{- define "pgbouncer-aurora.externalSecretHead" -}}
{{- $ := index . 0 -}}
apiVersion: {{ $.Values.externalSecret.apiVersion }}
kind: ExternalSecret
metadata:
  name: {{ index . 1 | quote }}
  namespace: {{ $.Release.Namespace | quote }}
  labels:
    {{- include "pgbouncer-aurora.labels" $ | nindent 4 }}
spec:
  refreshInterval: {{ $.Values.externalSecret.refreshInterval | quote }}
  secretStoreRef:
    name: {{ required "externalSecret.secretStoreRef.name is required when a Secret source is externalSecret" $.Values.externalSecret.secretStoreRef.name | quote }}
    kind: {{ $.Values.externalSecret.secretStoreRef.kind }}
  target:
    name: {{ index . 1 | quote }}
    creationPolicy: Owner
{{- end }}

{{- /* One ExternalSecret data entry. Argument: (list "<secretKey>" <remoteRef> "<values path for errors>"). */ -}}
{{- define "pgbouncer-aurora.externalSecretData" -}}
{{- $ref := index . 1 -}}
- secretKey: {{ index . 0 }}
  remoteRef:
    key: {{ required (printf "%s.key is required when the source is externalSecret" (index . 2)) $ref.key | quote }}
    {{- with $ref.property }}
    property: {{ . | quote }}
    {{- end }}
{{- end }}
