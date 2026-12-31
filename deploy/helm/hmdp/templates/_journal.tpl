{{- define "hmdp.journalServer" -}}
{{- include "hmdp.name" (dict "release" .Release.Name "component" "pay-journal") -}}
{{- end -}}

{{- define "hmdp.journalTrade" -}}
{{- include "hmdp.name" (dict "release" .Release.Name "component" "trade-journal") -}}
{{- end -}}

{{- define "hmdp.validateJournal" -}}
{{- $v := .Values -}}
{{- $j := $v.journalRPC -}}
{{- if not (kindIs "bool" $j.enabled) }}{{ fail "journalRPC.enabled must be a boolean" }}{{ end }}
{{- if omit $j "enabled" "paymentTLSSecret" "tradeTLSSecret" }}
  {{- fail "journalRPC accepts only enabled, paymentTLSSecret and tradeTLSSecret" }}
{{- end }}
{{- /* Prevent manual listener/target overrides even while the feature is off. */}}
{{- $sources := dict }}
{{- range $name, $component := $v.components }}
  {{- $_ := set $sources (printf "components.%s.env" $name) (default dict $component.env) }}
{{- end }}
{{- range $domain, $data := $v.secrets.create }}
  {{- if ne $domain "callers" }}
    {{- $_ := set $sources (printf "secrets.create.%s" $domain) $data }}
  {{- end }}
{{- end }}
{{- $managed := list "VOUCHER_ADMIN_USER_ID" "HMDP_PAYMENT_RPC_CALLER_TOKEN" "HMDP_KUBERNETES" "HMDP_KUBERNETES_PLAINTEXT" }}
{{- range $source, $env := $sources }}
  {{- range $key, $value := $env }}
    {{- if hasPrefix "HMDP_JOURNAL_RPC_" $key }}
      {{- fail (printf "%s may not set %s. Please use journalRPC" $source $key) }}
    {{- end }}
    {{- $wechat := and (eq $key "WECHATPAY_ENABLED") (eq (toString $value) "true") }}
    {{- if and $j.enabled (or (hasPrefix "HMDP_RPC_TLS_" $key) (has $key $managed) $wechat) }}
      {{- fail (printf "%s may not set %s during the journalRPC pilot" $source $key) }}
    {{- end }}
  {{- end }}
{{- end }}
{{- if $j.enabled }}
  {{- if not (and (kindIs "bool" $v.networkPolicy.enabled) $v.networkPolicy.enabled) }}
    {{- fail "journalRPC requires networkPolicy.enabled=true" }}
  {{- end }}
  {{- if $v.wechatpay.enabled }}{{ fail "journalRPC requires wechatpay.enabled=false" }}{{ end }}
  {{- if or (lt (int64 $v.admin.voucher) 1) (ne (toString (int64 $v.admin.voucher)) (toString $v.admin.voucher)) }}
    {{- fail "journalRPC requires a positive integer admin.voucher" }}
  {{- end }}
  {{- range $name := list "trade-rpc" "trade-worker" "payment-rpc" "payment-worker" }}
    {{- $component := index $v.components $name | default dict }}
    {{- $parts := splitList "-" $name }}
    {{- if or (ne $component.domain (first $parts)) (ne $component.kind (last $parts)) }}
      {{- fail (printf "journalRPC requires %s with its original domain and kind" $name) }}
    {{- end }}
  {{- end }}
  {{- $sales := "" }}
  {{- range $name := list "trade-rpc" "trade-worker" }}
    {{- $env := (index $v.components $name).env | default dict }}
    {{- range $key, $expected := dict "TRADE_REDEMPTION_ENABLED" "true" "TRADE_SIMULATED_PAYMENT" "true" "TRADE_PAYMENT_CHANNEL" "simulated" }}
      {{- if ne (toString (get $env $key)) $expected }}
        {{- fail (printf "journalRPC requires components.%s.env.%s=%s" $name $key $expected) }}
      {{- end }}
    {{- end }}
    {{- $flag := toString $env.TRADE_REDEMPTION_SALES }}
    {{- if or (not (has $flag (list "true" "false"))) (and $sales (ne $sales $flag)) }}
      {{- fail "journalRPC requires matching TRADE_REDEMPTION_SALES=true or false on trade-rpc and trade-worker" }}
    {{- end }}
    {{- $sales = $flag }}
  {{- end }}

  {{- $trade := include "hmdp.name" (dict "release" .Release.Name "component" "trade-rpc") }}
  {{- $reserved := list (include "hmdp.journalServer" .) (include "hmdp.journalTrade" .) $trade }}
  {{- if or (not (kindIs "slice" $v.rpcTransport.paymentClientDNSNames)) (not $v.rpcTransport.paymentClientDNSNames) }}
    {{- fail "rpcTransport.paymentClientDNSNames must list the simulator identities" }}
  {{- end }}
  {{- range $dns := $v.rpcTransport.paymentClientDNSNames }}
    {{- if or (not (kindIs "string" $dns)) (not (regexMatch "^[a-zA-Z0-9-]+([.][a-zA-Z0-9-]+)*$" $dns)) (has (lower $dns) $reserved) }}
      {{- fail "rpcTransport.paymentClientDNSNames must contain separate simulator identities only" }}
    {{- end }}
  {{- end }}

  {{- $used := list $v.ingress.tlsSecret $v.wechatpay.callbackTLSSecret $v.wechatpay.signingSecret $v.wechatpay.verificationSecret }}
  {{- if eq $v.secrets.names.trade $v.secrets.names.payment }}
    {{- fail "journalRPC requires separate Trade and Payment runtime Secrets" }}
  {{- end }}
  {{- range $domain, $secret := $v.secrets.names }}
    {{- if and (ne $domain "callers") (eq $secret $v.secrets.names.callers) }}
      {{- fail "journalRPC requires separate caller and runtime Secrets" }}
    {{- end }}
    {{- $used = append $used $secret }}
  {{- end }}
  {{- range $component, $_ := $v.components }}
    {{- $used = append $used (printf "%s-%s" $v.rpcTransport.secretPrefix $component) }}
  {{- end }}
  {{- range $pull := $v.image.pullSecrets }}
    {{- $used = append $used $pull.name }}
  {{- end }}
  {{- $secretPattern := "^[a-z0-9]([-a-z0-9]*[a-z0-9])?([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*$" }}
  {{- range $key := list "paymentTLSSecret" "tradeTLSSecret" }}
    {{- $secret := get $j $key }}
    {{- if or (not (kindIs "string" $secret)) (gt (len $secret) 253) (not (regexMatch $secretPattern $secret)) }}
      {{- fail (printf "journalRPC.%s must name a pre-created Secret" $key) }}
    {{- end }}
    {{- if has $secret $used }}
      {{- fail (printf "journalRPC.%s must use a dedicated Secret" $key) }}
    {{- end }}
    {{- $used = append $used $secret }}
  {{- end }}
{{- end }}
{{- end -}}
