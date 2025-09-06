# Multi-stage build for coordinator/router/datanode
FROM golang:1.22 as builder
WORKDIR /src
COPY . .
ARG TARGET=coord
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/${TARGET} ./cmd/${TARGET}

FROM gcr.io/distroless/base-debian12:nonroot
WORKDIR /app
ARG TARGET=coord
COPY --from=builder /out/${TARGET} /app/${TARGET}
USER nonroot:nonroot
ENTRYPOINT ["/app/coord"]

