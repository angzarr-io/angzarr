{{/* What selects a component's pods: (dict "root" $ "component" name). */}}
{{- define "angzarr.selector" -}}
app.kubernetes.io/name: {{ .component }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
{{- end }}

{{- define "angzarr.labels" -}}
{{ include "angzarr.selector" . }}
app.kubernetes.io/part-of: {{ .root.Release.Name }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ .root.Chart.Name }}-{{ .root.Chart.Version }}
{{- end }}

{{- define "angzarr.coordinatorImage" -}}
{{ .Values.coordinator.image }}{{ if .Values.coordinator.purge }}-purge{{ end }}:{{ .Values.coordinator.tag | default (printf "v%s" .Chart.AppVersion) }}
{{- end }}

{{/* Whether this run updates the databases: true, or empty. */}}
{{- define "angzarr.migrates" -}}
{{ if or .Values.migrate .Release.IsInstall }}true{{ end }}
{{- end }}

{{/* Both containers run as one user: a socket is its owner's alone. */}}
{{- define "angzarr.podSecurity" -}}
runAsNonRoot: true
runAsUser: 65532
runAsGroup: 65532
seccompProfile:
  type: RuntimeDefault
{{- end }}

{{- define "angzarr.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end }}

{{/* The component's own database: (dict "component" name "is" its entry). */}}
{{- define "angzarr.storeUrl" -}}
- name: ANGZARR_STORE_URL
  valueFrom:
    secretKeyRef:
      name: {{ .is.storeSecret | default (printf "%s-store" .component) }}
      key: url
{{- end }}
