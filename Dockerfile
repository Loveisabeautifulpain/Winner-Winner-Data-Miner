# Usage: services/collector.md. Never pass a key at build time.
FROM golang:1.22-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
ARG VERSION=docker
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-X main.version=${VERSION}" -o /collector ./cmd/collector

# Static image with CA certificates, no shell, non-root.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /collector /collector
# The default --data-dir is "data", so mount the data root at /data.
WORKDIR /
ENTRYPOINT ["/collector"]
