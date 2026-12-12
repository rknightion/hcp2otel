{{/*
Expand the name of the chart.
*/}}
{{- define "hcp2otel.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "hcp2otel.fullname" -}}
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
Create chart name and version as used by the chart label.
*/}}
{{- define "hcp2otel.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Common labels.
*/}}
{{- define "hcp2otel.labels" -}}
helm.sh/chart: {{ include "hcp2otel.chart" . }}
{{ include "hcp2otel.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- with .Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/*
Selector labels.
*/}}
{{- define "hcp2otel.selectorLabels" -}}
app.kubernetes.io/name: {{ include "hcp2otel.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/*
ServiceAccount name.
*/}}
{{- define "hcp2otel.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "hcp2otel.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/*
ConfigMap name.
*/}}
{{- define "hcp2otel.configMapName" -}}
{{- printf "%s-config" (include "hcp2otel.fullname" . | trunc 56 | trimSuffix "-") -}}
{{- end -}}

{{/*
PersistentVolumeClaim name.
*/}}
{{- define "hcp2otel.pvcName" -}}
{{- if .Values.persistence.existingClaim -}}
{{- .Values.persistence.existingClaim -}}
{{- else -}}
{{- printf "%s-data" (include "hcp2otel.fullname" . | trunc 58 | trimSuffix "-") -}}
{{- end -}}
{{- end -}}

{{/*
Webhook Service name.
*/}}
{{- define "hcp2otel.webhookServiceName" -}}
{{- printf "%s-webhook" (include "hcp2otel.fullname" . | trunc 55 | trimSuffix "-") -}}
{{- end -}}

{{/*
Container image reference.
*/}}
{{- define "hcp2otel.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository (.Values.image.tag | default .Chart.AppVersion) -}}
{{- end -}}
{{- end -}}

{{/*
Extract TCP ports from host:port listener strings.
*/}}
{{- define "hcp2otel.adminPort" -}}
{{- splitList ":" .Values.admin.listen | last -}}
{{- end -}}

{{- define "hcp2otel.prometheusPort" -}}
{{- splitList ":" .Values.prometheus.listen | last -}}
{{- end -}}

{{- define "hcp2otel.webhookPort" -}}
{{- splitList ":" .Values.webhook.listen | last -}}
{{- end -}}

{{/*
Validate single-writer safety, zero-inline-secret constraints, and listener separation.
Runs on every render even if --skip-schema-validation is passed to Helm.
*/}}
{{- define "hcp2otel.validateValues" -}}
{{- if or (hasKey .Values "autoscaling") (hasKey .Values "hpa") -}}
{{- fail "autoscaling/HPA is forbidden: hcp2otel is a single-writer deployment with an exclusive bbolt lock" -}}
{{- end -}}
{{- if ne (int .Values.replicaCount) 1 -}}
{{- fail (printf "replicaCount must be 1 for single-writer bbolt safety (got %v)" .Values.replicaCount) -}}
{{- end -}}
{{- if ne .Values.strategy.type "Recreate" -}}
{{- fail (printf "strategy.type must be Recreate so two pods never mount the bbolt PVC concurrently (got %q)" .Values.strategy.type) -}}
{{- end -}}
{{- if not .Values.persistence.enabled -}}
{{- fail "persistence.enabled must be true for single-writer checkpoint storage at /var/lib/hcp2otel" -}}
{{- end -}}
{{- if eq (len .Values.persistence.accessModes) 0 -}}
{{- fail "persistence.accessModes must specify ReadWriteOnce or ReadWriteOncePod" -}}
{{- end -}}
{{- range .Values.persistence.accessModes -}}
{{- if and (ne . "ReadWriteOnce") (ne . "ReadWriteOncePod") -}}
{{- fail (printf "persistence.accessModes must be ReadWriteOnce or ReadWriteOncePod, never %q" .) -}}
{{- end -}}
{{- end -}}
{{- if lt (int .Values.terminationGracePeriodSeconds) 30 -}}
{{- fail (printf "terminationGracePeriodSeconds must be >= 30 for clean checkpoint flush (got %v)" .Values.terminationGracePeriodSeconds) -}}
{{- end -}}
{{- if ne .Values.checkpoint.directory "/var/lib/hcp2otel" -}}
{{- fail (printf "checkpoint.directory must be /var/lib/hcp2otel to match the PVC mount (got %q)" .Values.checkpoint.directory) -}}
{{- end -}}
{{- if and .Values.serviceMonitor.enabled (not .Values.prometheus.enabled) -}}
{{- fail "serviceMonitor.enabled cannot be true when prometheus.enabled is false" -}}
{{- end -}}
{{- if and .Values.webhook.ingress.enabled (not .Values.webhook.enabled) -}}
{{- fail "webhook.ingress.enabled cannot be true when webhook.enabled is false" -}}
{{- end -}}
{{- if and .Values.webhook.ingress.enabled (eq (len .Values.webhook.ingress.hosts) 0) -}}
{{- fail "webhook.ingress.hosts must not be empty when webhook.ingress.enabled is true" -}}
{{- end -}}
{{- if and (not .Values.otlp.enabled) (not .Values.prometheus.enabled) -}}
{{- fail "at least one metric output must be enabled (otlp.enabled or prometheus.enabled)" -}}
{{- end -}}
{{- if ne .Values.service.type "ClusterIP" -}}
{{- fail (printf "service.type must be ClusterIP to keep admin and metrics listeners private (got %q)" .Values.service.type) -}}
{{- end -}}
{{- if not .Values.podSecurityContext.runAsNonRoot -}}
{{- fail "podSecurityContext.runAsNonRoot must be true" -}}
{{- end -}}
{{- if ne .Values.podSecurityContext.seccompProfile.type "RuntimeDefault" -}}
{{- fail "podSecurityContext.seccompProfile.type must be RuntimeDefault" -}}
{{- end -}}
{{- if not .Values.securityContext.readOnlyRootFilesystem -}}
{{- fail "securityContext.readOnlyRootFilesystem must be true" -}}
{{- end -}}
{{- if not .Values.securityContext.runAsNonRoot -}}
{{- fail "securityContext.runAsNonRoot must be true" -}}
{{- end -}}
{{- if .Values.securityContext.allowPrivilegeEscalation -}}
{{- fail "securityContext.allowPrivilegeEscalation must be false" -}}
{{- end -}}
{{- if ne .Values.securityContext.seccompProfile.type "RuntimeDefault" -}}
{{- fail "securityContext.seccompProfile.type must be RuntimeDefault" -}}
{{- end -}}
{{- if not (has "ALL" .Values.securityContext.capabilities.drop) -}}
{{- fail "securityContext.capabilities.drop must include ALL" -}}
{{- end -}}
{{- if and (eq (default "" .Values.existingSecret.name) "") (eq (len .Values.secretMounts) 0) -}}
{{- fail "at least one existingSecret.name or secretMounts entry is required; inline secrets are forbidden" -}}
{{- end -}}
{{- if ne (default "" .Values.existingSecret.name) "" -}}
{{- if not (regexMatch "^/run/secrets(/.*)?$" .Values.existingSecret.mountPath) -}}
{{- fail (printf "existingSecret.mountPath must be under /run/secrets (got %q)" .Values.existingSecret.mountPath) -}}
{{- end -}}
{{- end -}}
{{- range $sm := .Values.secretMounts -}}
{{- if not (regexMatch "^/run/secrets(/.*)?$" $sm.mountPath) -}}
{{- fail (printf "secretMounts[%q].mountPath must be under /run/secrets (got %q)" $sm.name $sm.mountPath) -}}
{{- end -}}
{{- end -}}
{{- range $idx, $org := .Values.terraform.organizations -}}
{{- if or (hasKey $org "token") (hasKey $org "token_env") (hasKey $org "secret") -}}
{{- fail (printf "terraform.organizations[%d]: inline token/token_env is forbidden; use token_file under /run/secrets/" $idx) -}}
{{- end -}}
{{- if not (regexMatch "^/run/secrets/.+" (default "" $org.token_file)) -}}
{{- fail (printf "terraform.organizations[%d].token_file must point under /run/secrets/ (got %q)" $idx (default "" $org.token_file)) -}}
{{- end -}}
{{- if hasKey $org "audit" -}}
{{- if or (hasKey $org.audit "token") (hasKey $org.audit "token_env") -}}
{{- fail (printf "terraform.organizations[%d].audit: inline token/token_env is forbidden; use token_file under /run/secrets/" $idx) -}}
{{- end -}}
{{- if and (hasKey $org.audit "token_file") (ne $org.audit.token_file "") (not (regexMatch "^/run/secrets/.+" $org.audit.token_file)) -}}
{{- fail (printf "terraform.organizations[%d].audit.token_file must point under /run/secrets/" $idx) -}}
{{- end -}}
{{- end -}}
{{- if hasKey $org "native_metrics" -}}
{{- if or (hasKey $org.native_metrics "token") (hasKey $org.native_metrics "token_env") -}}
{{- fail (printf "terraform.organizations[%d].native_metrics: inline token/token_env is forbidden; use token_file under /run/secrets/" $idx) -}}
{{- end -}}
{{- if and (hasKey $org.native_metrics "token_file") (ne $org.native_metrics.token_file "") (not (regexMatch "^/run/secrets/.+" $org.native_metrics.token_file)) -}}
{{- fail (printf "terraform.organizations[%d].native_metrics.token_file must point under /run/secrets/" $idx) -}}
{{- end -}}
{{- end -}}
{{- if hasKey $org "webhook" -}}
{{- if or (hasKey $org.webhook "secret") (hasKey $org.webhook "secret_env") -}}
{{- fail (printf "terraform.organizations[%d].webhook: inline secret/secret_env is forbidden; use secret_file under /run/secrets/" $idx) -}}
{{- end -}}
{{- if and (hasKey $org.webhook "secret_file") (ne $org.webhook.secret_file "") (not (regexMatch "^/run/secrets/.+" $org.webhook.secret_file)) -}}
{{- fail (printf "terraform.organizations[%d].webhook.secret_file must point under /run/secrets/" $idx) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if or (hasKey .Values.otlp "headers") (and (hasKey .Values.otlp "metrics") (hasKey .Values.otlp.metrics "headers")) (and (hasKey .Values.otlp "logs") (hasKey .Values.otlp.logs "headers")) (and (hasKey .Values.otlp "traces") (hasKey .Values.otlp.traces "headers")) -}}
{{- fail "inline otlp.headers are forbidden in Helm values/ConfigMap; use otlp.headersExistingSecret or mounted Secrets" -}}
{{- end -}}
{{- if and (hasKey .Values.otlp "headersExistingSecret") (ne (default "" .Values.otlp.headersExistingSecret.name) "") -}}
{{- $hs := .Values.otlp.headersExistingSecret -}}
{{- if and (eq (default "" $hs.key) "") (eq (default "" $hs.metricsKey) "") (eq (default "" $hs.logsKey) "") (eq (default "" $hs.tracesKey) "") -}}
{{- fail "otlp.headersExistingSecret requires at least one of key, metricsKey, logsKey, or tracesKey when name is set" -}}
{{- end -}}
{{- end -}}
{{- $adminPort := int (include "hcp2otel.adminPort" .) -}}
{{- $promPort := int (include "hcp2otel.prometheusPort" .) -}}
{{- $webhookPort := int (include "hcp2otel.webhookPort" .) -}}
{{- if or (lt $adminPort 1) (gt $adminPort 65535) (lt $promPort 1) (gt $promPort 65535) (lt $webhookPort 1) (gt $webhookPort 65535) -}}
{{- fail "admin.listen, prometheus.listen, and webhook.listen must specify ports between 1 and 65535" -}}
{{- end -}}
{{- if or (eq $adminPort $promPort) (eq $adminPort $webhookPort) (eq $promPort $webhookPort) -}}
{{- fail "admin.listen, prometheus.listen, and webhook.listen must use distinct ports" -}}
{{- end -}}
{{- end -}}
