{{/*
Helpers of the DAS chart.
*/}}

{{/* Name of the chart, overridable. */}}
{{- define "das.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Fully qualified name: the release name, with the chart name appended unless it is already part of it. */}}
{{- define "das.fullname" -}}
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

{{/* Labels common to every object. */}}
{{- define "das.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ include "das.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/* Selector labels of one component: dict "root" . "component" "gateway". Stable: they never change on upgrade. */}}
{{- define "das.selectorLabels" -}}
app.kubernetes.io/name: {{ include "das.name" .root }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{/* Common labels plus the component. */}}
{{- define "das.componentLabels" -}}
{{ include "das.labels" .root }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{/* Image of one role: <repository>-<role>:<tag>, the tag defaulting to the chart appVersion. */}}
{{- define "das.image" -}}
{{- printf "%s-%s:%s" .root.Values.image.repository .role (default .root.Chart.AppVersion .root.Values.image.tag) -}}
{{- end -}}

{{/* ServiceAccount the pods run as: the one the chart creates, a named existing one, or "default". */}}
{{- define "das.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "das.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/*
The agent config file of one role (dict "root" . "role" "gateway|manager|worker"): built-in defaults, then
config.common, then config.<role>, then the role itself, each layer overriding the one before. No secret ever goes here.
*/}}
{{- define "das.config" -}}
{{- $base := dict "health_port" 8081 "transports" (dict "jobs" "rabbitmq" "control" "grpc") "grpc" (dict "bind" "0.0.0.0:50051" "advertise_port" 50051) -}}
{{- if eq .role "gateway" -}}{{- $_ := set $base "http_port" 8080 -}}{{- end -}}
{{- $common := deepCopy (default (dict) .root.Values.config.common) -}}
{{- $own := deepCopy (default (dict) (index .root.Values.config .role)) -}}
{{- toYaml (mustMergeOverwrite (dict) $base $common $own (dict "role" .role)) -}}
{{- end -}}

{{/*
Environment of one role's container (dict "root" . "role" ...): the pod's own address and name, the credential-free
connection values, and every secretEnv entry as a secretKeyRef into existingSecret. A plain value replaces the
secretEnv entry of the same name. Only the connection secrets are required; the rest are optional keys.
*/}}
{{- define "das.env" -}}
{{- $root := .root -}}
{{- $plain := dict -}}
{{- $sentinel := eq (default "standalone" $root.Values.redis.mode) "sentinel" -}}
{{- if $sentinel -}}
{{- $_ := set $plain "DAS__REDIS__MODE" "sentinel" -}}
{{- $_ := set $plain "DAS__REDIS__SENTINELS" (join "," $root.Values.redis.sentinels) -}}
{{- $_ := set $plain "DAS__REDIS__MASTER_NAME" $root.Values.redis.masterName -}}
{{- $_ := set $plain "DAS__REDIS__DB" (toString (int $root.Values.redis.db)) -}}
{{- else if $root.Values.redis.url -}}{{- $_ := set $plain "DAS__REDIS__URL" $root.Values.redis.url -}}{{- end -}}
{{- if and $root.Values.rabbitmq.url (not (has .role (list "gateway" "controller"))) -}}{{- $_ := set $plain "DAS__RABBITMQ__URL" $root.Values.rabbitmq.url -}}{{- end -}}
{{- if and $root.Values.rabbitmq.managementUrl (eq .role "manager") -}}{{- $_ := set $plain "DAS__RABBITMQ__MANAGEMENT_URL" $root.Values.rabbitmq.managementUrl -}}{{- end -}}
{{- if ne .role "controller" }}
- name: DAS__GRPC__ADVERTISE_HOST
  valueFrom:
    fieldRef:
      fieldPath: status.podIP
{{- end }}
- name: DAS__AGENT_ID
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
{{- range $name, $value := $plain }}
- name: {{ $name }}
  value: {{ $value | quote }}
{{- end }}
{{- range $name, $key := (default (dict) (index $root.Values.secretEnv .role)) }}
{{- /* A Sentinel setup has no Redis URL: the default REDIS_URL entry is left out, not required. */ -}}
{{- if not (or (hasKey $plain $name) (and $sentinel (eq $name "DAS__REDIS__URL"))) }}
- name: {{ $name }}
  valueFrom:
    secretKeyRef:
      name: {{ $root.Values.existingSecret }}
      key: {{ $key }}
      {{- if not (has $name (list "DAS__API_KEYS" "DAS__REDIS__URL" "DAS__RABBITMQ__URL")) }}
      optional: true
      {{- end }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
The pod spec shared by the three roles (dict "root" . "role" ... "component" ... "resources" {...} "capabilities" "a,b").
*/}}
{{- define "das.podSpec" -}}
serviceAccountName: {{ include "das.serviceAccountName" .root }}
automountServiceAccountToken: false
terminationGracePeriodSeconds: {{ .root.Values.terminationGracePeriodSeconds }}
securityContext:
  seccompProfile:
    type: RuntimeDefault
{{- with .root.Values.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
affinity:
  podAntiAffinity:
    preferredDuringSchedulingIgnoredDuringExecution:
      - weight: 100
        podAffinityTerm:
          topologyKey: kubernetes.io/hostname
          labelSelector:
            matchLabels:
              {{- include "das.selectorLabels" (dict "root" .root "component" .component) | nindent 14 }}
containers:
  - name: das
    image: {{ include "das.image" (dict "root" .root "role" .role) | quote }}
    imagePullPolicy: {{ .root.Values.image.pullPolicy }}
    args: ["run", "--config", "/etc/das/config.yaml"]
    env:
      {{- include "das.env" (dict "root" .root "role" .role) | nindent 6 }}
      {{- if .capabilities }}
      - name: DAS__WORKER__CAPABILITIES
        value: {{ .capabilities | quote }}
      {{- end }}
      {{- if and .root.Values.lifecycle.preStopDrain.enabled (ne .role "gateway") }}
      # The key the preStop hook drains with, taken from the Secret. Optional: without it the drain fails and is skipped.
      - name: DAS_ADMIN_API_KEY
        valueFrom:
          secretKeyRef:
            name: {{ .root.Values.existingSecret }}
            key: {{ .root.Values.lifecycle.preStopDrain.adminKeySecretKey }}
            optional: true
      {{- end }}
    {{- if and .root.Values.lifecycle.preStopDrain.enabled (ne .role "gateway") }}
    {{- /* Take this pod out of dispatch before SIGTERM. The Secret key may hold the whole admin list: use its first
           key. A failed drain must not keep the pod from stopping, so the hook always exits 0. */}}
    {{- $url := default (printf "http://%s-gateway:%v" (include "das.fullname" .root) .root.Values.gateway.service.port) .root.Values.lifecycle.preStopDrain.gatewayUrl }}
    lifecycle:
      preStop:
        exec:
          command: {{ list "/bin/sh" "-c" (print "DAS_ADMIN_API_KEY=\"${DAS_ADMIN_API_KEY%%,*}\" das drain " (squote $url) " \"$DAS__AGENT_ID\" || true") | toJson }}
    {{- end }}
    ports:
      {{- if eq .role "gateway" }}
      - name: http
        containerPort: 8080
      {{- end }}
      - name: health
        containerPort: 8081
      - name: grpc
        containerPort: 50051
    startupProbe:
      httpGet: {path: /livez, port: health}
      periodSeconds: 3
      failureThreshold: 30
    livenessProbe:
      httpGet: {path: /livez, port: health}
      periodSeconds: 10
      failureThreshold: 3
    readinessProbe:
      httpGet: {path: /readyz, port: health}
      periodSeconds: 5
      failureThreshold: 2
    resources:
      {{- toYaml (default (dict) .resources) | nindent 6 }}
    securityContext:
      allowPrivilegeEscalation: false
      capabilities:
        drop: ["ALL"]
    volumeMounts:
      - name: config
        mountPath: /etc/das
        readOnly: true
volumes:
  - name: config
    configMap:
      name: {{ include "das.fullname" .root }}-{{ .role }}
{{- end -}}

{{/*
The secret fields of the agent configuration, as dotted paths (das.config.schema.SECRET_FIELDS; a test keeps the two
equal). An agent accepts them only from its environment or a secrets file, never from YAML.
*/}}
{{- define "das.secretFields" -}}
api_keys
admin_api_keys
llm.api_key
llm.aws_access_key_id
llm.aws_secret_access_key
llm.aws_session_token
tracing.otlp_headers
gateway.cursor_secret
webhook_secrets
redis.password
redis.sentinel_password
http.token
http_broker.token
kafka.sasl_password
kafka.ssl_key_password
{{- end -}}

{{/*
Refuse values that would put a secret into a ConfigMap or a manifest (das-multi-tenant Req 10.2). The chart never gets a
secret: it comes from the existing Secret through secretKeyRef. A value typed into the wrong place is refused: a secret
field of the agent configuration under config.*, or a URL with credentials in config.*. The message names the path and
never repeats the value (a schema pattern was tried for the URL values and rejected: Helm prints the value in its error).
*/}}
{{- define "das.refuseSecrets" -}}
{{- $urls := dict "redis.url" .Values.redis.url "rabbitmq.url" .Values.rabbitmq.url "rabbitmq.managementUrl" .Values.rabbitmq.managementUrl "lifecycle.preStopDrain.gatewayUrl" .Values.lifecycle.preStopDrain.gatewayUrl -}}
{{- range $name, $url := $urls -}}
{{- if regexMatch "://[^/\\s@]*@" (toString $url) -}}
{{- fail (printf "%s holds a URL with credentials: keep credentials in the Secret named by existingSecret (see secretEnv)" $name) -}}
{{- end -}}
{{- end -}}
{{- $config := .Values.config | default dict -}}
{{- range $section, $body := $config -}}
{{- range $path := splitList "\n" (include "das.secretFields" $) -}}
{{- $node := $body -}}
{{- range $part := splitList "." $path -}}
{{- if kindIs "map" $node -}}{{- $node = get $node $part -}}{{- else -}}{{- $node = "" -}}{{- end -}}
{{- end -}}
{{- if and $node (not (kindIs "invalid" $node)) -}}
{{- fail (printf "config.%s.%s is a secret and must not be set in values: put it in the Secret named by existingSecret and list it under secretEnv" $section $path) -}}
{{- end -}}
{{- end -}}
{{- if regexMatch "://[^/\\s@]*@" (toYaml $body) -}}
{{- fail (printf "config.%s holds a URL with credentials: keep credentials in the Secret named by existingSecret" $section) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
The Redis values (das-scale-resilience Req 1.1, 1.2, 1.3, 1.9): `standalone` takes `redis.url` and nothing of Sentinel;
`sentinel` takes 1 to 10 `host:port` in `redis.sentinels` and a `redis.masterName`, and no `redis.url`. `cluster` is
refused with the reason: the State_Store scripts update keys in different slots at once. A sentinel address never carries
credentials: the passwords come from the Secret (DAS__REDIS__PASSWORD, DAS__REDIS__SENTINEL_PASSWORD under secretEnv).
*/}}
{{- define "das.refuseRedis" -}}
{{- $redis := .Values.redis -}}
{{- $mode := default "standalone" $redis.mode -}}
{{- if eq $mode "cluster" -}}
{{- fail "redis.mode cluster is not supported: the State_Store scripts update keys in different slots at once, so Redis Cluster cannot run them; use standalone or sentinel" -}}
{{- end -}}
{{- if not (has $mode (list "standalone" "sentinel")) -}}
{{- fail (printf "redis.mode must be standalone or sentinel, not %s" $mode) -}}
{{- end -}}
{{- if eq $mode "sentinel" -}}
{{- if $redis.url -}}{{- fail "redis.url must not be set with redis.mode sentinel: name the sentinels in redis.sentinels instead" -}}{{- end -}}
{{- if not $redis.masterName -}}{{- fail "redis.masterName is required with redis.mode sentinel" -}}{{- end -}}
{{- if or (lt (len $redis.sentinels) 1) (gt (len $redis.sentinels) 10) -}}{{- fail "redis.sentinels needs 1 to 10 host:port entries with redis.mode sentinel" -}}{{- end -}}
{{- range $address := $redis.sentinels -}}
{{- if not (regexMatch "^[A-Za-z0-9]([A-Za-z0-9.-]{0,251}[A-Za-z0-9])?:[1-9][0-9]{0,4}$" (toString $address)) -}}
{{- fail "each entry of redis.sentinels must be host:port, without credentials" -}}
{{- end -}}
{{- if gt (int (last (splitList ":" (toString $address)))) 65535 -}}
{{- fail "each entry of redis.sentinels must be host:port with a port from 1 to 65535" -}}
{{- end -}}
{{- end -}}
{{- else -}}
{{- if or $redis.sentinels $redis.masterName -}}{{- fail "redis.sentinels and redis.masterName are only allowed with redis.mode sentinel" -}}{{- end -}}
{{- end -}}
{{- end -}}

{{/*
What the controller needs of the values (das-fleet-control design, "Membership"): it tells the Workers of a Pool by the
names of their pods, which Kubernetes shortens for a long Deployment name, and it never lets a Pool go to zero.
*/}}
{{- define "das.refuseController" -}}
{{- if .Values.controller.enabled -}}
{{- $max := int .Values.controller.maxReplicas -}}
{{- if and .Values.keda.enabled (or (lt (int .Values.keda.minReplicaCount) 1) (gt (int .Values.keda.maxReplicaCount) $max)) -}}
{{- fail "controller.enabled needs keda.minReplicaCount of at least 1 and keda.maxReplicaCount of at most controller.maxReplicas" -}}
{{- end -}}
{{- range $worker := .Values.workers -}}
{{- $name := printf "%s-worker-%s" (include "das.fullname" $) $worker.name -}}
{{- if gt (len $name) 47 -}}
{{- fail (printf "with controller.enabled the Deployment name %s must have at most 47 characters: shorten the release name or workers.name" $name) -}}
{{- end -}}
{{- if gt (int (default 1 $worker.replicas)) $max -}}
{{- fail (printf "workers %s asks for more replicas than controller.maxReplicas" $worker.name) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Refuse to render a grace period shorter than the graceful shutdown (das-multi-tenant Req 10.4).
A pod gets SIGTERM, then SIGKILL after terminationGracePeriodSeconds; the agents need limits.shutdown_timeout to
finish what they run, and 10 seconds of margin for the rest of the shutdown.
*/}}
{{/*
The console resolves the Gateway at request time, so it needs the cluster DNS address (das-quality Req 10.3); an
Ingress needs its host.
*/}}
{{- define "das.refuseConsole" -}}
{{- if .Values.console.enabled -}}
{{- if not .Values.console.resolver -}}
{{- fail "console.enabled needs console.resolver: the address of the cluster DNS server (kubectl -n kube-system get svc kube-dns), for example 10.96.0.10" -}}
{{- end -}}
{{- if and .Values.console.ingress.enabled (not .Values.console.ingress.host) -}}
{{- fail "console.ingress.enabled needs console.ingress.host" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "das.validate" -}}
{{- include "das.refuseSecrets" . -}}
{{- include "das.refuseConsole" . -}}
{{- include "das.refuseRedis" . -}}
{{- include "das.refuseController" . -}}
{{- $shutdown := int (dig "common" "limits" "shutdown_timeout" 30 (.Values.config | default dict)) -}}
{{- $minimum := add $shutdown 10 | int -}}
{{- $grace := int .Values.terminationGracePeriodSeconds -}}
{{- if lt $grace $minimum -}}
{{- fail (printf "terminationGracePeriodSeconds is %d but must be at least limits.shutdown_timeout (%d) + 10 = %d, or pods are killed before their graceful shutdown finishes" $grace $shutdown $minimum) -}}
{{- end -}}
{{- end -}}
