FROM golang:1.21 AS builder
WORKDIR /app
COPY go.mod .
COPY main.go .
RUN CGO_ENABLED=0 GOOS=linux go build -o collector .

FROM debian:bookworm-slim
COPY --from=builder /app/collector /collector
EXPOSE 8080
ENTRYPOINT ["/collector"]
