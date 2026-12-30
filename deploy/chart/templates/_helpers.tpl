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
{{ .Values.coordinator.image }}{{ if .Values.coordinator.delete }}-delete{{ end }}:{{ include "angzarr.coordinatorTag" . }}
{{- end }}

{{- define "angzarr.coordinatorTag" -}}
{{ .Values.coordinator.tag | default (printf "v%s" .Chart.AppVersion) }}
{{- end }}

{{/* The scheduler's, from the same registry and of the same tag. */}}
{{- define "angzarr.schedulerImage" -}}
{{ regexReplaceAll "[^/]+$" .Values.coordinator.image "angzarr-scheduler-pod" }}:{{ include "angzarr.coordinatorTag" . }}
{{- end }}

{{/* What a coordinator is told of the application, beside a program or with the scheduler
inside: (dict "root" $ "component" name "is" its entry). */}}
{{- define "angzarr.application" -}}
{{ include "angzarr.storeUrl" . }}
- name: ANGZARR_EVENT_BUS_URL
  valueFrom:
    secretKeyRef:
      name: {{ .root.Values.eventBusSecret }}
      key: url
{{- with include "angzarr.eventBusName" .root }}
{{ . }}
{{- end }}
- name: ANGZARR_STOP_WITHIN
  value: {{ .root.Values.stopSeconds }}s
{{- end }}

{{/* How others find an aggregate: its entry is named agg- and the name of its streams. */}}
{{- define "angzarr.service" -}}
apiVersion: v1
kind: Service
metadata:
  name: {{ .component }}
  labels:
    {{- include "angzarr.labels" . | nindent 4 }}
spec:
  selector:
    {{- include "angzarr.selector" . | nindent 4 }}
  # Not the management port, which is an operator's and asks nobody who they are.
  ports:
    - name: calls
      port: 50051
      targetPort: calls
      appProtocol: kubernetes.io/h2c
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

{{/* What has Kubernetes restart a program that hangs, unless its component says not to:
(dict "is" its entry "service" the name that the coordinator answers for it). */}}
{{- define "angzarr.hangs" -}}
{{- if not (and (hasKey .is "restartHung") (not .is.restartHung)) -}}
# The coordinator's port, which all containers of the pod share, and its answer: it asks
# the program, which listens on a socket. One that the coordinator has lost sight of, for
# it still starts or has ended, does not hang.
livenessProbe:
  grpc:
    port: 50052
    service: {{ .service }}
  periodSeconds: 10
  failureThreshold: 3
  timeoutSeconds: 2
  # Not the pod's time: one that hangs has nothing to finish, and its stop hook would
  # wait all that time for a drain that does not come.
  terminationGracePeriodSeconds: 1
{{- end }}
{{- end }}

{{- /* The application's name on its broker, another for each installation, unless
`coordinator.env` has one. No namespace's and no release's name has a `_`, so no two
installations are given one name. A release's may have a dot, which a stream's may not. */}}
{{- define "angzarr.eventBusName" -}}
{{- $chosen := false }}
{{- range .Values.coordinator.env }}
{{- if eq .name "ANGZARR_EVENT_BUS_NAME" }}{{ $chosen = true }}{{ end }}
{{- end }}
{{- if not $chosen -}}
- name: ANGZARR_EVENT_BUS_NAME
  value: {{ printf "%s_%s" .Release.Namespace (.Release.Name | replace "." "_") | quote }}
{{- end }}
{{- end }}
