# syntax=docker/dockerfile:1.29

FROM --platform=$BUILDPLATFORM golang:1.27.5-bookworm@sha256:d4287285014a0f2664e06158c254c19ac707abbdc2120e66cf6a5b6b6d29ed8f AS builder

ARG TARGETOS=linux
ARG TARGETARCH
ARG VERSION=dev
ARG COMMIT=none
ARG DATE=1970-01-01T00:00:00Z

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

RUN set -eu; \
    arch="${TARGETARCH:-$(go env GOARCH)}"; \
    CGO_ENABLED=0 GOOS="${TARGETOS}" GOARCH="${arch}" GOWORK=off \
        go build -trimpath -buildvcs=false \
        -ldflags="-s -w -X main.version=${VERSION} -X main.commit=${COMMIT} -X main.date=${DATE}" \
        -o /out/hcp2otel ./cmd/hcp2otel; \
    install -d -m 0750 -o 65532 -g 65532 /out/rootfs/var/lib/hcp2otel; \
    install -d -m 0750 -o 0 -g 65532 /out/rootfs/etc/hcp2otel

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab

ARG VERSION=dev
ARG COMMIT=none
ARG DATE=1970-01-01T00:00:00Z

LABEL org.opencontainers.image.title="hcp2otel" \
      org.opencontainers.image.description="HCP Terraform telemetry exporter for OpenTelemetry and Prometheus" \
      org.opencontainers.image.source="https://github.com/rknightion/hcp2otel" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${COMMIT}" \
      org.opencontainers.image.created="${DATE}"

COPY --from=builder --chmod=0755 /out/hcp2otel /usr/local/bin/hcp2otel
COPY --from=builder /out/rootfs/var /var
COPY --from=builder /out/rootfs/etc /etc

USER 65532:65532
WORKDIR /var/lib/hcp2otel
STOPSIGNAL SIGTERM

EXPOSE 8080 9464

ENTRYPOINT ["/usr/local/bin/hcp2otel"]
CMD ["--config", "/etc/hcp2otel/config.yaml"]
