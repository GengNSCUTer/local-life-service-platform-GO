ARG GO_BUILDER=golang:1.27.1
FROM ${GO_BUILDER} AS build
ARG GOPROXY
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd ./cmd
COPY internal ./internal
COPY common ./common
COPY app ./app
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /out/hmdp-api ./cmd/api && \
    CGO_ENABLED=0 go build -trimpath -o /out/hmdp-worker ./cmd/worker

FROM scratch AS api
COPY --from=build /out/hmdp-api /hmdp-api
USER 65532:65532
ENTRYPOINT ["/hmdp-api"]

FROM scratch AS worker
COPY --from=build /out/hmdp-worker /hmdp-worker
USER 65532:65532
ENTRYPOINT ["/hmdp-worker"]
