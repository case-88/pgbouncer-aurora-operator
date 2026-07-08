# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.26.4 AS builder
WORKDIR /workspace

ARG TARGETOS
ARG TARGETARCH

COPY go.mod go.sum ./
RUN go mod download

COPY . .
# Dual binaries, single image: the operator Deployment runs /manager and the
# PgBouncer Pod's init/sidecar containers run /agent from the same tag, so
# the operator/agent contract cannot skew across image versions.
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /manager ./cmd/manager && \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /agent ./cmd/agent

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /
COPY --from=builder /manager /manager
COPY --from=builder /agent /agent
USER 65532:65532
ENTRYPOINT ["/manager"]
