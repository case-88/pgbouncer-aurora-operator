# §5.15 · 이미지 하나에 두 바이너리(/manager, /agent). ENTRYPOINT 는 Agent 라서 CR 의 spec.agent.image 가 비면 Manager 이미지를 그대로 Agent 로 쓴다(D-50).
# Manager Deployment 는 command: ["/manager"] 로 띄운다.
# 기반 이미지는 tag 와 함께 multi-arch index digest 로 고정한다. tag 를 옮길 때 digest 도 함께 바꾼다
# (docker buildx imagetools inspect <image:tag> 의 Digest).
FROM --platform=$BUILDPLATFORM golang:1.27.2@sha256:820153096fda4de6ac1b7194d12e416b7dd8f4e9a33d17e0345b111b945162d8 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/manager ./cmd/manager \
 && CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/agent ./cmd/agent

# Aurora verify-full 의 루트 CA. Go 시스템 pool 에 없으므로 이미지에 넣고 PGSSLROOTCERT 로 가리킨다(D-31).
# 내려받은 번들을 checksum 으로 확인한다. AWS 가 번들을 바꾸면 빌드가 멈춘다 — 새 번들을 확인하고
# RDS_CA_BUNDLE_SHA256 을 갱신한다. 파일만 받는 단계라 빌드 머신 아키텍처로 돌린다.
FROM --platform=$BUILDPLATFORM alpine:3.21@sha256:bc21487101ae47172509130ee1092cc273a831968d64b617776d1f69c81e42ab AS certs
ARG RDS_CA_BUNDLE_SHA256=90a6f1a7978a1b1b096dca6c57511ca48d3b8cf052f8e704baf358f34ea2f21b
RUN apk add --no-cache ca-certificates curl \
 && mkdir -p /out/etc/ssl/rds \
 && curl -fsSL https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem -o /out/etc/ssl/rds/global-bundle.pem \
 && echo "$RDS_CA_BUNDLE_SHA256  /out/etc/ssl/rds/global-bundle.pem" | sha256sum -c -

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=certs /out/etc/ssl/rds/global-bundle.pem /etc/ssl/rds/global-bundle.pem
COPY --from=build /out/manager /manager
COPY --from=build /out/agent /agent
# 숫자 UID 로 적는다. runAsNonRoot: true 인 Pod 에서 kubelet 이 이미지의 USER 가
# 문자열이면 non-root 임을 검증하지 못하고 CreateContainerConfigError 로 거부한다.
# 65532 는 distroless 의 nonroot 와 같은 사용자다.
USER 65532:65532
ENTRYPOINT ["/agent"]
