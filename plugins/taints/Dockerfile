# The plugin binary is built on the host by `make build-plugins` and copied
# from bin/. Build from the repository root:
#
#   docker build -f plugins/taints/Dockerfile -t nodehealth-engine/plugin-taints:dev .
FROM gcr.io/distroless/static-debian12:nonroot
LABEL org.opencontainers.image.title="node-health-engine plugin taints" \
      org.opencontainers.image.description="node-health-engine plugin that counts the taints of a node"
COPY --chmod=0555 bin/plugin-taints /taints
USER 65532:65532
ENTRYPOINT ["/taints"]
