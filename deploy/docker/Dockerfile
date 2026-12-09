ARG GO_IMAGE=golang:1.27.1
ARG RUNTIME_IMAGE=alpine:3.24.4
FROM ${GO_IMAGE} AS build
WORKDIR /src
ARG GOPROXY=https://proxy.golang.org,direct
COPY . .
ARG COMPONENT
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    case "$COMPONENT" in \
      gateway) main=app/gateway/api ;; \
      payment-callback) main=app/payment/callback ;; \
      user-rpc|shop-rpc|trade-rpc|social-rpc|payment-rpc) main="app/${COMPONENT%-rpc}/rpc" ;; \
      user-worker|trade-worker|social-worker|payment-worker) main="app/${COMPONENT%-worker}/worker" ;; \
      *) echo "Unknown COMPONENT: $COMPONENT" >&2; exit 1 ;; \
    esac && \
    CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/hmdp "./$main"

FROM ${RUNTIME_IMAGE}
COPY --from=build /out/hmdp /usr/local/bin/hmdp
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/hmdp"]
