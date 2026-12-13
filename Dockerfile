# §5.15 · 이미지 하나에 두 바이너리(/manager, /agent). ENTRYPOINT 는 Agent 라서 CR 의 spec.agent.image 가 비면 Manager 이미지를 그대로 Agent 로 쓴다(D-50).
# Manager Deployment 는 command: ["/manager"] 로 띄운다.
FROM --platform=$BUILDPLATFORM golang:1.27.2 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/manager ./cmd/manager \
 && CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/agent ./cmd/agent

# Aurora verify-full 의 루트 CA. Go 시스템 pool 에 없으므로 이미지에 넣고 PGSSLROOTCERT 로 가리킨다(D-31).
FROM alpine:3.21 AS certs
RUN apk add --no-cache ca-certificates curl \
 && mkdir -p /out/etc/ssl/rds \
 && curl -fsSL https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem -o /out/etc/ssl/rds/global-bundle.pem

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=certs /out/etc/ssl/rds/global-bundle.pem /etc/ssl/rds/global-bundle.pem
COPY --from=build /out/manager /manager
COPY --from=build /out/agent /agent
# 숫자 UID 로 적는다. runAsNonRoot: true 인 Pod 에서 kubelet 이 이미지의 USER 가
# 문자열이면 non-root 임을 검증하지 못하고 CreateContainerConfigError 로 거부한다.
# 65532 는 distroless 의 nonroot 와 같은 사용자다.
USER 65532:65532
ENTRYPOINT ["/agent"]
