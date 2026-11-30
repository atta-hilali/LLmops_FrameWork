# Ollama without its GPU files. The official image needs about 10 GB, which is
# mostly GPU libraries. On a computer with a GPU, use ollama/ollama instead.
#
# The official archive is checked, unpacked and deleted in one step, so it is
# never saved in an image layer.
FROM debian:bookworm-slim AS download
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl zstd \
    && rm -rf /var/lib/apt/lists/*
ARG OLLAMA_VERSION=0.40.19
ARG OLLAMA_SHA256=8eb99f9dd91c82f4c51a2c891415bfbdf07bd43f627d82514c47dfd613d2070f
RUN set -eu; \
    file=/tmp/ollama.tar.zst; \
    curl -fsSL -o "$file" "https://github.com/ollama/ollama/releases/download/v${OLLAMA_VERSION}/ollama-linux-amd64.tar.zst"; \
    echo "${OLLAMA_SHA256}  $file" | sha256sum --check; \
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
