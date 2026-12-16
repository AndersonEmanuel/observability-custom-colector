# Log Sentinel collector image, Go version (ADR-0016). It uses the Go collector's grouped
# COLLECTOR_* settings documented in docs/README.md.
#
#   docker build -t log-sentinel-collector:dev .
#
# The runtime stage holds one static binary and the public CA certificates: no shell, no package
# manager, no operating system packages to patch. Modules are verified against go.sum.
#
ARG GO_IMAGE=golang:1.27.5-bookworm@sha256:d4287285014a0f2664e06158c254c19ac707abbdc2120e66cf6a5b6b6d29ed8f

FROM --platform=$BUILDPLATFORM ${GO_IMAGE} AS build
ARG TARGETOS TARGETARCH
ARG VERSION=dev
ENV CGO_ENABLED=0 GOTOOLCHAIN=local GOFLAGS=-mod=readonly
WORKDIR /build
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags "-s -w -X main.version=$VERSION" \
        -o /out/log-sentinel-collector ./cmd/log-sentinel-collector

FROM scratch AS runtime
LABEL org.opencontainers.image.title="log-sentinel-collector" \
      org.opencontainers.image.description="Read-only Kubernetes telemetry collector for Log Sentinel"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/log-sentinel-collector /log-sentinel-collector
# For a 64 MiB limit: collect garbage early, and harder near the limit. The manifests raise it.
ENV GOGC=50 GOMEMLIMIT=48MiB
USER 10001:10001
ENTRYPOINT ["/log-sentinel-collector"]
