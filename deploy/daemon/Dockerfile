# The build context is produced by tests/deployment/image.py from a retained binary.
FROM scratch
COPY rootfs/ /
ENV TOKIO_WORKER_THREADS=2 RAYON_NUM_THREADS=2
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/rsigma"]
