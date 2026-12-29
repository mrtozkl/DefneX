{{- define "defnex.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "defnex.fullname" -}}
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

{{- define "defnex.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ include "defnex.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "defnex.selectorLabels" -}}
app.kubernetes.io/name: {{ include "defnex.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "defnex.secretName" -}}
{{- if .Values.existingSecret -}}
{{- .Values.existingSecret -}}
{{- else -}}
{{- printf "%s-secrets" (include "defnex.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "defnex.metadataName" -}}
{{- printf "%s-metadata-pg" (include "defnex.fullname" . | trunc 51 | trimSuffix "-") -}}
{{- end -}}

{{- define "defnex.metadataEnv" -}}
{{- $pg := .Values.metadataPostgres | default dict -}}
{{- $bundled := eq $pg.mode "bundled" -}}
{{- if or $bundled (eq $pg.mode "external") -}}
- name: DEFNEX_METADATA_HOST
  value: {{ if $bundled }}{{ include "defnex.metadataName" . | quote }}{{ else }}{{ required "metadataPostgres.external.host is required" $pg.external.host | quote }}{{ end }}
- name: DEFNEX_METADATA_PORT
  value: {{ if $bundled }}"5432"{{ else }}{{ $pg.external.port | quote }}{{ end }}
- name: DEFNEX_METADATA_DATABASE
  value: {{ if $bundled }}"defnex"{{ else }}{{ $pg.external.database | quote }}{{ end }}
- name: DEFNEX_METADATA_USER
  value: {{ if $bundled }}"defnex"{{ else }}{{ $pg.external.user | quote }}{{ end }}
- name: DEFNEX_METADATA_TLS
  value: {{ if $bundled }}"false"{{ else }}{{ $pg.external.tls | quote }}{{ end }}
- name: DEFNEX_METADATA_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ $pg.existingSecret | quote }}
      key: {{ if or $bundled (eq (default "app-password" $pg.external.passwordKey) "app-password") }}app-password{{ else }}{{ $pg.external.passwordKey | quote }}{{ end }}
{{- if and (not $bundled) $pg.external.caSecret }}
- name: DEFNEX_METADATA_CA_FILE
  value: /etc/defnex/metadata/ca.crt
{{- end }}
{{- end }}
{{- end -}}

{{- define "defnex.pgRefreshEnv" -}}
{{- $seconds := toString .Values.pgPasswordRefreshSeconds -}}
{{- if or (not (regexMatch "^[0-9]{1,5}$" $seconds)) (gt (int $seconds) 86400) -}}
{{- fail "pgPasswordRefreshSeconds must be 0 through 86400" -}}
{{- end -}}
{{- if and (ne (int $seconds) 0) (not (has .Values.metadataPostgres.mode (list "external" "bundled"))) -}}
{{- fail "pgPasswordRefreshSeconds requires managed PostgreSQL" -}}
{{- end -}}
- name: DEFNEX_PG_PASSWORD_REFRESH_SECONDS
  value: {{ $seconds | quote }}
{{- end -}}

{{- define "defnex.credentialEnv" -}}
{{- $ctx := .root -}}
{{- if not (has $ctx.Values.metadataPostgres.mode (list "external" "bundled")) }}
{{- fail "credentialSecret requires managed PostgreSQL" }}
{{- end }}
{{- if has .name (list (include "defnex.secretName" $ctx) $ctx.Values.metadataPostgres.existingSecret $ctx.Values.controlPlane.auth.oidcSecret $ctx.Values.controlPlane.auth.passwordSecret $ctx.Values.controlPlane.auth.scopesSecret $ctx.Values.controlPlane.auth.sessionSecret $ctx.Values.archiveS3.existingSecret $ctx.Values.metadataBackup.existingSecret $ctx.Values.dlqKeySecret) }}
{{- fail "Use a dedicated credentialSecret" }}
{{- end }}
{{- range $key := list "DEFNEX_SECRET_BINDINGS" "DEFNEX_VAULT_ADDR" "DEFNEX_VAULT_CA_FILE" "DEFNEX_AWS_AGENT_PORT" }}
- name: {{ $key }}
  valueFrom:
    secretKeyRef:
      name: {{ $.name | quote }}
      key: {{ $key }}
      optional: {{ ne $key "DEFNEX_SECRET_BINDINGS" }}
{{- end }}
- name: DEFNEX_VAULT_TOKEN_FILE
  value: /etc/defnex/providers/vault-token
- name: DEFNEX_AWS_AGENT_TOKEN_FILE
  value: /etc/defnex/providers/aws-agent-token
{{- end -}}

{{/* Share the connection key selection between UI and worker pods.
     Do not let unrelated keys in an external Secret configure the process. */}}
{{- define "defnex.connectionEnv" -}}
{{- $root := .root -}}
{{- $keys := dict -}}
{{- if not $root.Values.workspace.rawToml -}}
{{- range $id := .ids -}}
{{- $db := get $root.Values.workspace.databases ($id | default "") | default dict -}}
{{- range $field := list "password" "uri" "connection_string" "access_key_id" "secret_access_key" "polaris_client_id" "polaris_client_secret" -}}
{{- $value := get $db $field | default "" -}}
{{- if and $value (has $field (list "password" "access_key_id" "secret_access_key" "polaris_client_secret" "uri" "connection_string")) (not (regexMatch `^\$\{[a-zA-Z_][a-zA-Z0-9_]*\}$` $value)) -}}
{{- fail (printf "Store %s.%s in a Secret and use a whole-field credential reference" $id $field) -}}
{{- end -}}
{{- range $ref := regexFindAll `\$\{[a-zA-Z_][a-zA-Z0-9_]*\}` $value -1 -}}
{{- $_ := set $keys (trimSuffix "}" (trimPrefix "${" $ref)) true -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- range $key := .extra -}}
{{- $_ := set $keys $key true -}}
{{- end -}}
{{- range $key := keys $keys | sortAlpha }}
{{- if or (not (regexMatch "^[A-Za-z_][A-Za-z0-9_]*$" $key)) (and (hasPrefix "DEFNEX_" $key) (not (hasPrefix "DEFNEX_DB_" $key))) (hasPrefix "LD_" $key) (has $key (list "PATH" "HOME" "HTTP_PROXY" "HTTPS_PROXY" "ALL_PROXY" "SSL_CERT_FILE" "SSL_CERT_DIR")) }}
{{- fail "Only connection credentials are allowed in workspace secretKeys" }}
{{- end }}
- name: {{ $key | quote }}
  valueFrom:
    secretKeyRef:
      name: {{ include "defnex.secretName" $root | quote }}
      key: {{ $key | quote }}
{{- end -}}
{{- end -}}
