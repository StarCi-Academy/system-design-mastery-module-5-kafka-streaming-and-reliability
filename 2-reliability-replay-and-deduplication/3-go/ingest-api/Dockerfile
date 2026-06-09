# Stage 1: build the Go binary.
FROM golang:1.22-alpine AS builder

WORKDIR /app

# Copy all source first so go mod tidy can resolve imports before download.
COPY . .

# go mod tidy generates go.sum from module proxy; then build.
RUN go mod tidy && \
    CGO_ENABLED=0 GOOS=linux go build -o ingest-api .

# Stage 2: minimal runtime image.
FROM alpine:3.19

WORKDIR /app

# Copy the binary from the build stage.
COPY --from=builder /app/ingest-api .

# Run as non-root for security.
RUN adduser -D appuser
USER appuser

EXPOSE 3000

CMD ["./ingest-api"]
