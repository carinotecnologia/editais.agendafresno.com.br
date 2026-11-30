# Build Stage
FROM --platform=$BUILDPLATFORM golang:1.23-alpine AS builder

WORKDIR /app

# Install ca-certificates
RUN apk add --no-cache ca-certificates git

# Cache dependencies
COPY go.mod ./
COPY go.sum* ./
RUN go mod download || true

# Copy source
COPY . .

# Target ARM64 / Multi-arch
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH:-arm64} go build -ldflags="-s -w" -o editais-web ./cmd/server

# Final Stage (minimal scratch / alpine)
FROM alpine:3.20

WORKDIR /app
RUN apk add --no-cache ca-certificates tzdata
ENV TZ=America/Sao_Paulo

COPY --from=builder /app/editais-web /app/editais-web
COPY --from=builder /app/web /app/web

EXPOSE 8080

ENTRYPOINT ["/app/editais-web"]
