# Build stage — download modules and compile.
FROM golang:1.22-alpine AS build
WORKDIR /app
# Copy module files first; tidy/download caches modules as a separate layer.
COPY go.mod go.sum* ./
RUN go mod download
# Copy source and build a statically linked binary.
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o ordering-kafka .

# Runtime stage — scratch keeps the image tiny.
FROM alpine:3.19
WORKDIR /app
COPY --from=build /app/ordering-kafka .
# Port 3000 matches producer port convention used across all languages.
EXPOSE 3000
ENTRYPOINT ["/app/ordering-kafka"]
