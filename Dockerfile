# The manager binary is built on the host by `make build` (see the Makefile)
# and copied from bin/. Keeping Go out of the image build makes rebuilds
# fast and keeps the image to the locked dependencies of go.mod.
FROM gcr.io/distroless/static-debian12:nonroot
LABEL org.opencontainers.image.title="node-health-engine" \
      org.opencontainers.image.description="Kubernetes operator that checks node health by launching plugin Pods on nodes"
COPY --chmod=0555 bin/manager /manager
USER 65532:65532
ENTRYPOINT ["/manager"]
