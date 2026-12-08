# syntax=docker/dockerfile:1
# MinIO built from a pinned upstream release tag; cross-compiled natively for the target architecture.
FROM --platform=$BUILDPLATFORM golang:1.24.6-bookworm AS build
ARG TARGETOS=linux
ARG TARGETARCH
ENV CGO_ENABLED=0
RUN GOOS=$TARGETOS GOARCH=$TARGETARCH go install github.com/minio/minio@RELEASE.2025-09-07T16-13-09Z \
 && (cp /go/bin/minio /minio 2>/dev/null || cp /go/bin/${TARGETOS}_${TARGETARCH}/minio /minio)
FROM debian:bookworm-slim
COPY --from=build /minio /usr/local/bin/minio
ENTRYPOINT ["minio"]
CMD ["server","/data","--console-address",":9001"]
