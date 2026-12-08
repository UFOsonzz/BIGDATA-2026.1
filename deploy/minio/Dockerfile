FROM golang:1.24.6-bookworm AS build
ENV CGO_ENABLED=0 GOMAXPROCS=2
RUN go install github.com/minio/minio@RELEASE.2025-09-07T16-13-09Z
FROM flink:1.20.3-scala_2.12-java17@sha256:6a2b771c073b523e43d72b46e338ce6cef25e969965444f6afe1b0bb15fa9772
USER root
COPY --from=build /go/bin/minio /usr/local/bin/minio
ENTRYPOINT ["minio"]
CMD ["server","/data","--console-address",":9001"]
