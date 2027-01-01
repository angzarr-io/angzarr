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

{{/* The image of a component's coordinator: (dict "root" $ "component" name "is" its entry).
The scheduler's has the scheduler inside: its entry's, or from the same registry and of the
same tag as the others'. */}}
{{- define "angzarr.coordinatorImage" -}}
{{- $of := .root.Values.coordinator }}
{{- $tag := $of.tag | default (printf "v%s" .root.Chart.AppVersion) }}
{{- if ne .component "agg-scheduler" -}}
{{ $of.image }}{{ if $of.delete }}-delete{{ end }}:{{ $tag }}
{{- else -}}
{{ .is.image | default (printf "%s:%s" (regexReplaceAll "[^/]+$" $of.image "angzarr-scheduler-pod") $tag) }}
{{- end }}
{{- end }}

{{/* Refuses what an entry says that means nothing for the scheduler: (its entry). */}}
{{- define "angzarr.schedulerTakes" -}}
{{- $why := dict
  "upcaster" "its events are angzarr's own, whose old forms each release of it reads"
  "handleFrom" "it is an aggregate, which records what it is told and handles no history"
  "streamsAtOnce" "it is an aggregate, which handles no events"
  "deadLetterAfterCrashes" "it is an aggregate, which handles no events"
  "restartHung" "it has no program of yours beside its coordinator to be debugged or restarted" }}
{{- range $value, $because := $why }}
{{- if hasKey $ $value }}
{{- fail (printf "agg-scheduler takes no `%s`: %s. Take it out of components.agg-scheduler" $value $because) }}
{{- end }}
{{- end }}
{{- end }}

{{/* A component's coordinator, as a container: (dict "root" $ "component" name "is" its entry).
The scheduler's is the pod's only one, with nothing to share a socket with, so what the
entry says of env and resources is said of it. */}}
{{- define "angzarr.coordinator" -}}
{{- $isAlone := eq .component "agg-scheduler" -}}
{{- $values := .root.Values -}}
- name: coordinator
  image: {{ include "angzarr.coordinatorImage" . }}
  imagePullPolicy: IfNotPresent
  {{- if not $isAlone }}
  restartPolicy: Always
  {{- end }}
  env:
    {{- if not $isAlone }}
    - name: ANGZARR_SOCKET
      value: /run/angzarr/component/component.sock
    # For an ingester; with any other program the coordinator closes it.
    - name: ANGZARR_COORDINATOR_SOCKET
      value: /run/angzarr/coordinator/coordinator.sock
    {{- if .is.upcaster }}
    - name: ANGZARR_UPCASTER_SOCKET
      value: /run/angzarr/upcaster/upcaster.sock
    {{- end }}
    {{- end }}
    {{- include "angzarr.application" . | nindent 4 }}
    {{- with .is.handleFrom }}
    - name: ANGZARR_HANDLE_FROM
      value: {{ . | quote }}
    {{- end }}
    {{- with .is.streamsAtOnce }}
    - name: ANGZARR_STREAMS_AT_ONCE
      value: {{ int64 . | quote }}
    {{- end }}
    {{- /* Asked whether it is there: 0 is a number here, and nothing to Helm. */}}
    {{- if hasKey .is "deadLetterAfterCrashes" }}
    - name: ANGZARR_DEAD_LETTER_AFTER_CRASHES
      value: {{ int64 .is.deadLetterAfterCrashes | quote }}
    {{- end }}
    {{- /* Each name once: of two, a server-side apply takes neither. */}}
    {{- $own := ternary .is.env list $isAlone | default list }}
    {{- $names := dict }}
    {{- if .is.handleFrom }}{{ $_ := set $names "ANGZARR_HANDLE_FROM" true }}{{ end }}
    {{- if .is.streamsAtOnce }}{{ $_ := set $names "ANGZARR_STREAMS_AT_ONCE" true }}{{ end }}
    {{- if hasKey .is "deadLetterAfterCrashes" }}{{ $_ := set $names "ANGZARR_DEAD_LETTER_AFTER_CRASHES" true }}{{ end }}
    {{- range $own }}{{ $_ := set $names .name true }}{{ end }}
    {{- $said := dict }}
    {{- range concat $own $values.coordinator.env }}{{ $_ := set $said .name true }}{{ end }}
    {{- if not (hasKey $said "OTEL_RESOURCE_ATTRIBUTES") }}
    # Whose measures and traces they are: others have components of the same names.
    - name: OTEL_RESOURCE_ATTRIBUTES
      value: service.namespace={{ include "angzarr.applicationName" .root }}
    {{- end }}
    {{- range $values.coordinator.env }}
    {{- if not (hasKey $names .name) }}
    {{- toYaml (list .) | nindent 4 }}
    {{- end }}
    {{- end }}
    {{- with $own }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
  ports:
    - name: calls
      containerPort: 50051
    - name: management
      containerPort: 50052
    {{- if not $isAlone }}
    - name: drained
      containerPort: 50053
    {{- end }}
  # Alive without the program, which starts only once this has.
  startupProbe:
    grpc:
      port: 50052
      service: angzarr-liveness
    periodSeconds: 1
    failureThreshold: 60
  livenessProbe:
    grpc:
      port: 50052
      service: angzarr-liveness
    periodSeconds: 10
  # The pod's readiness: the program is there and is described.
  readinessProbe:
    grpc:
      port: 50052
      service: angzarr-readiness
    periodSeconds: 5
  lifecycle:
    preStop:
      exec:
        command: [/usr/local/bin/{{ ternary "angzarr-scheduler-pod" "angzarr-coordinator" $isAlone }}, drain]
  securityContext:
    {{- include "angzarr.containerSecurity" .root | nindent 4 }}
  resources:
    {{- toYaml (ternary .is.resources dict $isAlone | default $values.coordinator.resources) | nindent 4 }}
  {{- if not $isAlone }}
  volumeMounts:
    - name: angzarr
      mountPath: /run/angzarr
  {{- end }}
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

{{/* The component's tables: the application's database, or the component's own, and in
either a schema of the component's name: (dict "root" $ "component" name "is" its entry). */}}
{{- define "angzarr.storeUrl" -}}
- name: ANGZARR_STORE_URL
  valueFrom:
    secretKeyRef:
      name: {{ .is.storeSecret | default .root.Values.storeSecret }}
      key: url
- name: ANGZARR_STORE_SCHEMA
  value: {{ .component | quote }}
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

{{- /* The application's name, another for each installation. No namespace's and no release's
name has a `_`, so no two installations are given one name. A release's may have a dot, which
the name of a stream on a broker may not. */}}
{{- define "angzarr.applicationName" -}}
{{ .Release.Namespace }}_{{ .Release.Name | replace "." "_" }}
{{- end }}

{{- /* Its name on its broker, unless `coordinator.env` has one. */}}
{{- define "angzarr.eventBusName" -}}
{{- $chosen := false }}
{{- range .Values.coordinator.env }}
{{- if eq .name "ANGZARR_EVENT_BUS_NAME" }}{{ $chosen = true }}{{ end }}
{{- end }}
{{- if not $chosen -}}
- name: ANGZARR_EVENT_BUS_NAME
  value: {{ include "angzarr.applicationName" . | quote }}
{{- end }}
{{- end }}
