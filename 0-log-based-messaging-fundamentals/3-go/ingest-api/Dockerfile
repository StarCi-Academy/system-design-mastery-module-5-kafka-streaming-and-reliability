# Build stage: compile with Go toolchain
FROM golang:1.22-alpine AS build
WORKDIR /app
COPY go.mod .
COPY . .
# go mod tidy generates go.sum and downloads all declared dependencies.
RUN go mod tidy
RUN go build -o ingest-api .

# Run stage: minimal scratch image
FROM alpine:3.19
WORKDIR /app
COPY --from=build /app/ingest-api .
EXPOSE 3000
ENTRYPOINT ["./ingest-api"]
