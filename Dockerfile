FROM rclone/rclone:1.76.0 AS rclone
FROM golang:1.26-alpine3.23 AS build
WORKDIR /src
COPY go.mod *.go ./
RUN CGO_ENABLED=0 go test ./... && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /app .

FROM alpine:3.23
RUN apk add --no-cache ca-certificates tzdata && adduser -D -u 10001 gateway && \
    mkdir -p /data /drives/backups /drives/photos && chown -R gateway /data /drives
COPY --from=rclone /usr/local/bin/rclone /usr/local/bin/rclone
COPY --from=build /app /usr/local/bin/s3-drive-gateway
USER gateway
WORKDIR /data
EXPOSE 8080 9000
HEALTHCHECK --interval=15s --timeout=4s --retries=4 CMD wget -q -O- http://127.0.0.1:8080/healthz || exit 1
ENTRYPOINT ["/usr/local/bin/s3-drive-gateway"]
