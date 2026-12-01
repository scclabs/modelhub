{{/* Chart name, overridable via nameOverride. */}}
{{- define "modelhub.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Release-scoped name. */}}
{{- define "modelhub.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 40 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 40 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 40 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "modelhub.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "modelhub.labels" -}}
helm.sh/chart: {{ include "modelhub.chart" . }}
{{ include "modelhub.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: modelhub
{{- end }}

{{- define "modelhub.selectorLabels" -}}
app.kubernetes.io/name: {{ include "modelhub.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "modelhub.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "modelhub.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "modelhub.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}

{{/* Object names shared by the deployment flags and the manifests. */}}
{{- define "modelhub.webhookService" -}}{{ include "modelhub.fullname" . }}-webhook{{- end }}
{{- define "modelhub.certSecret" -}}{{ include "modelhub.fullname" . }}-webhook-cert{{- end }}
{{- define "modelhub.mutatingName" -}}{{ include "modelhub.fullname" . }}-mutating{{- end }}
{{- define "modelhub.validatingName" -}}{{ include "modelhub.fullname" . }}-validating{{- end }}

{{/* Excluded namespaces: the configured list plus the release namespace. */}}
{{- define "modelhub.excludedNamespaces" -}}
{{- $list := .Values.systemExcludedNamespaces | default list -}}
{{- if not (has .Release.Namespace $list) -}}
{{- $list = append $list .Release.Namespace -}}
{{- end -}}
{{- toJson $list -}}
{{- end }}

{{- define "modelhub.serviceAccountUser" -}}
system:serviceaccount:{{ .Release.Namespace }}:{{ include "modelhub.serviceAccountName" . }}
{{- end }}

{{/* cert-manager CA injection annotation. */}}
{{- define "modelhub.caInjection" -}}
{{- if .Values.webhook.certManager.enabled }}
annotations:
  cert-manager.io/inject-ca-from: {{ .Release.Namespace }}/{{ include "modelhub.fullname" . }}-webhook
{{- end }}
{{- end }}
