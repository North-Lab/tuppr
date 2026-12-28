# renovate: datasource=github-releases depName=cloudnative-pg/cloudnative-pg
ARG CNPG_VERSION=v1.31.0
# renovate: datasource=github-releases depName=kubernetes/kubernetes
ARG KUBECTL_VERSION=v1.37.4

# Runs on the build host's platform and only downloads, so arm64 needs no QEMU.
FROM --platform=$BUILDPLATFORM alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2 AS download
ARG CNPG_VERSION
ARG KUBECTL_VERSION
ARG TARGETARCH
RUN apk add --no-cache curl
WORKDIR /download
RUN set -eux; \
    url="https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl"; \
    curl -fsSL --retry 3 -o kubectl "${url}"; \
    curl -fsSL --retry 3 -o kubectl.sha256 "${url}.sha256"; \
    echo "$(cat kubectl.sha256)  kubectl" | sha256sum -c -
RUN set -eux; \
    case "${TARGETARCH}" in \
      amd64) arch=x86_64 ;; \
      arm64) arch=arm64 ;; \
      *) echo "unsupported architecture: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    version="${CNPG_VERSION#v}"; \
    url="https://github.com/cloudnative-pg/cloudnative-pg/releases/download/${CNPG_VERSION}"; \
    archive="kubectl-cnpg_${version}_linux_${arch}.tar.gz"; \
    curl -fsSL --retry 3 -O "${url}/${archive}"; \
    curl -fsSL --retry 3 -o checksums.txt "${url}/cnpg-${version}-checksums.txt"; \
    grep -F "  ${archive}" checksums.txt | grep -v '\.sbom\.json$' > archive.sha256; \
    sha256sum -c archive.sha256; \
    tar -xzf "${archive}" kubectl-cnpg

# Debian for bash with GNU coreutils and grep. No RUN here: it would need QEMU.
FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
COPY --from=download --chown=0:0 --chmod=0755 /download/kubectl /download/kubectl-cnpg /usr/local/bin/
USER 65532:65532
