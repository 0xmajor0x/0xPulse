# The plugin binary is built on the host by `make build-plugins` and copied
# from bin/. Build from the repository root:
#
#   docker build -f test/plugins/params/Dockerfile -t 0xpulse/plugin-params:dev .
FROM gcr.io/distroless/static-debian12:nonroot
LABEL org.opencontainers.image.title="0xpulse plugin params" \
      org.opencontainers.image.description="0xpulse test plugin that reports the numbers of its params"
COPY --chmod=0555 bin/plugin-params /params
USER 65532:65532
ENTRYPOINT ["/params"]
