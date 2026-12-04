{{/* Common name helpers */}}
{{- define "atomic.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "atomic.fullname" -}}
{{- printf "%s-%s" .Release.Name (include "atomic.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "atomic.labels" -}}
app.kubernetes.io/name: {{ include "atomic.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end -}}

{{- define "atomic.workerSelectorLabels" -}}
app.kubernetes.io/name: {{ include "atomic.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: worker
{{- end -}}

{{- define "atomic.driverSelectorLabels" -}}
app.kubernetes.io/name: {{ include "atomic.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: driver
{{- end -}}

{{- define "atomic.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}

{{/* Standing workers may use their own image (e.g. the generic atomic-worker image). */}}
{{- define "atomic.workerImage" -}}
{{- $repo := default .Values.image.repository .Values.worker.image.repository -}}
{{- $tag := default (default .Chart.AppVersion .Values.image.tag) .Values.worker.image.tag -}}
{{ $repo }}:{{ $tag }}
{{- end -}}

{{- define "atomic.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "atomic.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/* Headless service name workers are reachable through (DNS A records = pods). */}}
{{- define "atomic.workerService" -}}
{{- printf "%s-workers" (include "atomic.fullname" .) -}}
{{- end -}}

{{- define "atomic.authSecretName" -}}
{{- default (printf "%s-auth" (include "atomic.fullname" .)) .Values.auth.existingSecret -}}
{{- end -}}

{{/* ATOMIC_AUTH_TOKEN from the Secret; one list item, indent at the call site. */}}
{{- define "atomic.authEnv" -}}
- name: ATOMIC_AUTH_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "atomic.authSecretName" . }}
      key: {{ .Values.auth.secretKey }}
{{- end -}}

{{/* Writable /tmp for a read-only root filesystem, plus the optional TLS secret. */}}
{{- define "atomic.volumes" -}}
- name: tmp
  emptyDir:
    sizeLimit: {{ .Values.tmpSizeLimit }}
{{- if .Values.tls.enabled }}
- name: tls
  secret:
    secretName: {{ required "tls.secretName is required when tls.enabled=true" .Values.tls.secretName }}
{{- end }}
{{- end -}}

{{- define "atomic.volumeMounts" -}}
- name: tmp
  mountPath: /tmp
{{- if .Values.tls.enabled }}
- name: tls
  mountPath: /etc/atomic/tls
  readOnly: true
{{- end }}
{{- end -}}
