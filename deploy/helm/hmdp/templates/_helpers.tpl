{{- define "hmdp.name" -}}
{{- printf "%s-%s" .release .component | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "hmdp.selector" -}}
app.kubernetes.io/name: hmdp
app.kubernetes.io/instance: {{ .release | quote }}
app.kubernetes.io/component: {{ .component | quote }}
{{- end -}}

{{- define "hmdp.client" -}}
Target: {{ printf "dns:///%s:8080" (include "hmdp.name" .) | quote }}
BalancerName: round_robin
NonBlock: true
Timeout: {{ .timeout }}
{{- end -}}

{{- define "hmdp.config" -}}
Name: {{ .component }}
Mode: pro
Shutdown:
  WrapUpTime: 1s
  WaitTime: 25s
DevServer:
  Enabled: false
# Kubernetes credentials come from environment references in the Deployment.
CallerToken: ""
{{- if eq .component "gateway" }}
Host: 0.0.0.0
Port: 8080
Timeout: 7000
DisableLegacyProxy: true
MediaLocal: true
ShopAdminID: {{ .root.Values.admin.shop | int64 }}
VoucherAdminID: {{ .root.Values.admin.voucher | int64 }}
Redis:
  Addr: {{ .root.Values.redis.address | quote }}
  Username: {{ .root.Values.redis.sessionUsername | quote }}
  PoolSize: {{ .root.Values.redis.poolSize }}
UserRPC:
  {{- include "hmdp.client" (dict "release" .release "component" "user-rpc" "timeout" 3000) | nindent 2 }}
ShopRPC:
  {{- include "hmdp.client" (dict "release" .release "component" "shop-rpc" "timeout" 3000) | nindent 2 }}
TradeRPC:
  {{- include "hmdp.client" (dict "release" .release "component" "trade-rpc" "timeout" 7500) | nindent 2 }}
SocialRPC:
  {{- include "hmdp.client" (dict "release" .release "component" "social-rpc" "timeout" 3500) | nindent 2 }}
{{- else }}
ListenOn: 0.0.0.0:8080
Health: true
Timeout: {{ ternary 7500 3500 (eq .component "trade-rpc") }}
{{- if or (eq .component "user-rpc") (eq .component "shop-rpc") }}
MySQL: {}
StoreRedis:
  Addr: {{ .root.Values.redis.address | quote }}
  PoolSize: {{ .root.Values.redis.poolSize }}
{{- end }}
{{- if eq .component "user-rpc" }}
ProfileOutbox: true
{{- end }}
{{- if eq .component "shop-rpc" }}
AdminID: {{ .root.Values.admin.shop | int64 }}
{{- end }}
{{- if or (eq .component "trade-rpc") (eq .component "social-rpc") }}
ShopRPC:
  {{- include "hmdp.client" (dict "release" .release "component" "shop-rpc" "timeout" 1000) | nindent 2 }}
{{- end }}
{{- if eq .component "social-rpc" }}
UserRPC:
  {{- include "hmdp.client" (dict "release" .release "component" "user-rpc" "timeout" 600) | nindent 2 }}
{{- end }}
{{- end }}
{{- end -}}

{{- define "hmdp.tlsCallers" -}}
{{- $gateway := include "hmdp.name" (dict "release" .release "component" "gateway") -}}
{{- $social := include "hmdp.name" (dict "release" .release "component" "social-rpc") -}}
{{- $trade := include "hmdp.name" (dict "release" .release "component" "trade-rpc") -}}
{{- if eq .component "payment-rpc" -}}
{{- required "rpcTransport.paymentClientDNSNames is required" .root.Values.rpcTransport.paymentClientDNSNames | join " " -}}
{{- else if eq .component "shop-rpc" -}}
{{- join " " (list $gateway $social $trade) -}}
{{- else if eq .component "user-rpc" -}}
{{- join " " (list $gateway $social) -}}
{{- else -}}
{{- $gateway -}}
{{- end -}}
{{- end -}}

{{- define "hmdp.wechatVerificationEnv" -}}
- {name: WECHATPAY_APP_ID, value: {{ required "wechatpay.appID is required" .Values.wechatpay.appID | quote }}}
- {name: WECHATPAY_MERCHANT_ID, value: {{ required "wechatpay.merchantID is required" .Values.wechatpay.merchantID | quote }}}
- {name: WECHATPAY_PLATFORM_SERIAL, value: {{ required "wechatpay.platformSerial is required" .Values.wechatpay.platformSerial | quote }}}
- {name: WECHATPAY_VERIFY_DIR, value: "/etc/hmdp-wechat-verify"}
{{- end -}}
