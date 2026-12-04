# Ollama without its GPU files. The official image needs about 10 GB, which is
# mostly GPU libraries. On a computer with a GPU, use ollama/ollama instead.
#
# It works on amd64 (Intel and AMD) and on arm64 (for example, Apple Silicon).
# Docker sets TARGETARCH. When you change the version, change both checksums.
#
# The official archive is checked, unpacked and deleted in one step, so it is
# never saved in an image layer.
FROM debian:bookworm-slim AS download
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl zstd \
    && rm -rf /var/lib/apt/lists/*
ARG OLLAMA_VERSION=0.40.19
ARG OLLAMA_SHA256_AMD64=8eb99f9dd91c82f4c51a2c891415bfbdf07bd43f627d82514c47dfd613d2070f
ARG OLLAMA_SHA256_ARM64=29e1dd8826628d73c49655b497c70cb3f3c40f7d0d43ca8f8a150a4e6e4dbc72
ARG TARGETARCH
RUN set -eu; \
    case "$TARGETARCH" in \
        amd64) checksum="$OLLAMA_SHA256_AMD64" ;; \
        arm64) checksum="$OLLAMA_SHA256_ARM64" ;; \
        *) echo "Ollama has no build for: $TARGETARCH"; exit 1 ;; \
    esac; \
    file=/tmp/ollama.tar.zst; \
    curl -fsSL --retry 5 -o "$file" "https://github.com/ollama/ollama/releases/download/v${OLLAMA_VERSION}/ollama-linux-${TARGETARCH}.tar.zst"; \
    echo "${checksum}  $file" | sha256sum --check; \
    mkdir /ollama; \
    zstd -d -c "$file" | tar -x -C /ollama \
        --exclude='*cuda*' --exclude='*vulkan*' --exclude='*rocm*' --exclude='*mlx*'; \
    rm "$file"; \
    test -x /ollama/bin/ollama

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 1000 ollama \
    && mkdir -p /models \
    && chown ollama /models
COPY --from=download /ollama/bin/ollama /usr/bin/ollama
COPY --from=download /ollama/lib/ollama /usr/lib/ollama
ENV OLLAMA_HOST=0.0.0.0:11434 OLLAMA_MODELS=/models
USER ollama
VOLUME /models
EXPOSE 11434
HEALTHCHECK --interval=10s --timeout=5s --retries=12 CMD ["ollama", "list"]
ENTRYPOINT ["ollama"]
CMD ["serve"]
