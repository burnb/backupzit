# Context is the output of packaging/glacier/build.sh.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:aafe993665bf6200db38a02c11a9351e782a84b6a45e7f33b6695638c88e3931
ARG VERSION
ARG REVISION
LABEL org.opencontainers.image.title="BackupZit Glacier" \
      org.opencontainers.image.source="https://github.com/burnb/backupzit" \
      org.opencontainers.image.licenses="AGPL-3.0-only" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"
COPY backupzit-server /usr/bin/backupzit-server
COPY backupzit-agent.exe /usr/share/backupzit/dist/
COPY LICENSE THIRD_PARTY_LICENSES.txt GLACIER-RU.md /usr/share/doc/backupzit-server/
COPY --chown=10001:10001 data/ /var/lib/backupzit/
ENV BACKUPZIT_CONTAINER=docker \
    BACKUPZIT_DATA_DIR=/var/lib/backupzit \
    BACKUPZIT_LISTEN=:8443 \
    HOME=/var/lib/backupzit
USER 10001:10001
WORKDIR /var/lib/backupzit
VOLUME /var/lib/backupzit
EXPOSE 8443
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s \
  CMD ["/usr/bin/backupzit-server", "--healthcheck"]
ENTRYPOINT ["/usr/bin/backupzit-server"]
