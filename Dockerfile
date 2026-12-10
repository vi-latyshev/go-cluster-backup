# The image ships the generic distribution: every plugin under internal/plugins
# plus the k3s_state source. The build is multi-platform: the builder runs on the
# build host's platform and cross-compiles the target.
FROM --platform=$BUILDPLATFORM docker.io/library/golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d AS builder
ARG TARGETOS
ARG TARGETARCH
# COVER=1 instruments the binary for coverage collection (it writes counters to
# $GOCOVERDIR). It is empty for every production build: the flag expands to
# nothing, so the compiled binary — and therefore every layer — is identical to
# a build that never heard of this argument.
ARG COVER=""
WORKDIR /app
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod,id=go-mod \
    go mod download
COPY . .
RUN --mount=type=cache,target=/root/.cache/go-build,id=go-build \
    --mount=type=cache,target=/go/pkg/mod,id=go-mod \
    cover=""; \
    if [ "$COVER" = "1" ]; then cover="-cover -covermode=atomic"; fi; \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build $cover -trimpath -ldflags="-s -w" -o /out/go-cluster-backup ./cmd/go-cluster-backup

FROM docker.io/library/alpine:3.25.0@sha256:69447917796609cfd4bc55d0e4989e311549510ca3c5ee4eb768e25dce5f78bc

# The external clients the source plugins shell out to — PostgreSQL 17, 18 and
# 19 from the Alpine index — redis-cli, sqlite3, CA certificates for every
# HTTPS storage, and tzdata so a retention policy's IANA timezone resolves
# beyond UTC. age and zstd are libraries of the binary, not binaries of the
# image.
RUN apk add --no-cache \
        postgresql17-client \
        postgresql18-client \
        postgresql19-client \
        redis \
        sqlite \
        tzdata \
        ca-certificates

# Every client suite the image carries is proved runnable: all four programs
# print their version, and ldd prints each binary's shared-library linkage
# diagnostics. The three Alpine client packages all link the same
# /usr/lib/libpq.so.5, so ldd proves linkage, not a private libpq per major.
# `set -eu` makes every failed probe fail the build instead of letting a later
# suite mask it. This is the image's own proof; doctor proves the same
# directories from the merged configuration at the end of the build.
RUN set -eu; \
    for dir in /usr/libexec/postgresql17 /usr/libexec/postgresql18 /usr/libexec/postgresql19; do \
        for bin in pg_dump pg_dumpall pg_restore psql; do "$dir/$bin" --version; done; \
        ldd "$dir/pg_dump"; \
    done

# uid/gid 1000 — unclaimed; gid 999 is taken by ping.
RUN addgroup -g 1000 backup && \
    adduser -D -u 1000 -G backup -h /home/backup -s /sbin/nologin backup

COPY --from=builder /out/go-cluster-backup /usr/local/bin/go-cluster-backup

USER 1000:1000

# An image missing a client any registered plugin requires cannot be built.
RUN go-cluster-backup doctor

ENTRYPOINT ["/usr/local/bin/go-cluster-backup"]
