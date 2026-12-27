# Stage 1: Compile pure-Go static binary (zero CGO, zero external dependencies)
FROM docker.io/library/golang:1.25-alpine AS builder
ARG APP_VERSION=v1.0.0
WORKDIR /build
COPY go.mod ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath \
    -ldflags="-s -w -X main.buildVersion=${APP_VERSION}" \
    -o /out/server ./cmd/server

# Stage 2: Minimal hardened non-root runtime (~13 MiB total)
FROM docker.io/library/alpine:3.21
RUN apk --no-cache add ca-certificates tzdata && \
    addgroup -g 65532 -S nonroot && \
    adduser -u 65532 -S -G nonroot -H nonroot
WORKDIR /app
COPY --from=builder /out/server /app/server

USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/app/server"]
