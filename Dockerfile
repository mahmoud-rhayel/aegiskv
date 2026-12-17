# syntax=docker/dockerfile:1.7
#
# AegisKV node and CLI image: static, CGO-free binaries on distroless
# "nonroot" (uid 65532). No shell, no package manager.
#
# Base images are pinned by digest. They are build arguments so a registry
# mirror can be substituted without editing this file.
ARG GO_IMAGE=golang:1.27-alpine@sha256:5f45016684b61f62471a0fb44e9f5db16a4583df2cd2897c8e601123415c124d
ARG RUNTIME_IMAGE=gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab

FROM ${GO_IMAGE} AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOFLAGS=-trimpath GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download && go mod verify
COPY cmd ./cmd
COPY client ./client
COPY gen ./gen
COPY internal ./internal
ARG VERSION=dev
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -ldflags "-s -w -X main.version=${VERSION}" -o /out/aegiskv ./cmd/aegiskv && \
    go build -ldflags "-s -w -X main.version=${VERSION}" -o /out/aegisctl ./cmd/aegisctl && \
    mkdir -p /out/data

FROM ${RUNTIME_IMAGE}
ARG VERSION=dev
LABEL org.opencontainers.image.title="AegisKV" \
      org.opencontainers.image.description="Security-hardened, Raft-replicated key-value store" \
      org.opencontainers.image.source="https://github.com/mahmoud-rhayel/aegiskv" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}"
COPY --from=build /out/aegiskv /out/aegisctl /usr/local/bin/
# A fresh named volume mounted at /data inherits this ownership.
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532:65532
# 7000 client gRPC, 7001 Raft peer gRPC, 8443 HTTPS API + metrics (all mTLS).
EXPOSE 7000 7001 8443
VOLUME ["/data"]
ENTRYPOINT ["/usr/local/bin/aegiskv"]
CMD ["serve"]
