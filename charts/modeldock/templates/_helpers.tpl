{{/* Chart name, overridable via nameOverride. */}}
{{- define "modeldock.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Release-scoped name. */}}
{{- define "modeldock.fullname" -}}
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

{{- define "modeldock.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "modeldock.labels" -}}
helm.sh/chart: {{ include "modeldock.chart" . }}
{{ include "modeldock.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: modeldock
{{- end }}

{{- define "modeldock.selectorLabels" -}}
app.kubernetes.io/name: {{ include "modeldock.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "modeldock.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "modeldock.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "modeldock.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}

{{/* Object names shared by the deployment flags and the manifests. */}}
{{- define "modeldock.webhookService" -}}{{ include "modeldock.fullname" . }}-webhook{{- end }}
{{- define "modeldock.certSecret" -}}{{ include "modeldock.fullname" . }}-webhook-cert{{- end }}
{{- define "modeldock.mutatingName" -}}{{ include "modeldock.fullname" . }}-mutating{{- end }}
{{- define "modeldock.validatingName" -}}{{ include "modeldock.fullname" . }}-validating{{- end }}

{{/* Excluded namespaces: the configured list plus the release namespace. */}}
{{- define "modeldock.excludedNamespaces" -}}
{{- $list := .Values.systemExcludedNamespaces | default list -}}
{{- if not (has .Release.Namespace $list) -}}
{{- $list = append $list .Release.Namespace -}}
{{- end -}}
{{- toJson $list -}}
{{- end }}

{{- define "modeldock.serviceAccountUser" -}}
system:serviceaccount:{{ .Release.Namespace }}:{{ include "modeldock.serviceAccountName" . }}
{{- end }}

{{/* cert-manager CA injection annotation. */}}
{{- define "modeldock.caInjection" -}}
{{- if .Values.webhook.certManager.enabled }}
annotations:
  cert-manager.io/inject-ca-from: {{ .Release.Namespace }}/{{ include "modeldock.fullname" . }}-webhook
{{- end }}
{{- end }}
