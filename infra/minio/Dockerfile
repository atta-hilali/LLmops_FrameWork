# MinIO, built from its last official release.
#
# MinIO no longer publishes Docker images or binaries, and its GitHub repository
# is read-only. The commit is checked, so the source cannot change unnoticed.
FROM golang:1.24.13-alpine3.23 AS build
RUN apk add --no-cache git
ARG MINIO_TAG=RELEASE.2025-10-15T17-29-55Z
ARG MINIO_COMMIT=9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a
# Download, build and clean up in one step, so the Go cache (several GB) is never
# saved in an image layer. -p 2 limits how much memory the build needs.
RUN set -eu; \
    git clone --quiet --depth 1 --branch "$MINIO_TAG" https://github.com/minio/minio.git /src; \
    cd /src; \
    test "$(git rev-parse HEAD)" = "$MINIO_COMMIT"; \
    flags="$(MINIO_RELEASE=RELEASE go run buildscripts/gen-ldflags.go "${MINIO_TAG#RELEASE.}")"; \
    CGO_ENABLED=0 go build -p 2 -tags kqueue -trimpath -ldflags "$flags" -o /minio .; \
    rm -rf /src /root/.cache/go-build /go/pkg/mod

FROM alpine:3.23.8
RUN apk add --no-cache ca-certificates \
    && adduser -D -u 1000 minio \
    && mkdir /data \
    && chown minio /data
COPY --from=build /minio /usr/local/bin/minio
USER minio
VOLUME /data
EXPOSE 9000 9001
HEALTHCHECK --interval=10s --timeout=5s --retries=12 \
    CMD wget -q -O /dev/null http://127.0.0.1:9000/minio/health/live
ENTRYPOINT ["minio"]
CMD ["server", "/data", "--console-address", ":9001"]
