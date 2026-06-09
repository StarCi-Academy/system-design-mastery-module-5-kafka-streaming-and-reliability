# Stage 1: build.
FROM golang:1.22-alpine AS builder

WORKDIR /app

# Copy all source first so go mod tidy can resolve imports before download.
COPY . .

# go mod tidy generates go.sum from module proxy; then build.
RUN go mod tidy && \
    CGO_ENABLED=0 GOOS=linux go build -o reliability-consumer .

# Stage 2: minimal runtime.
FROM alpine:3.19

WORKDIR /app

COPY --from=builder /app/reliability-consumer .

RUN adduser -D appuser
USER appuser

CMD ["./reliability-consumer"]
