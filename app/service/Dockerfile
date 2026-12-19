FROM golang:1.21 AS builder
WORKDIR /app
COPY go.mod .
COPY main.go .
RUN CGO_ENABLED=0 GOOS=linux go build -o service .

FROM scratch
COPY --from=builder /app/service /service
EXPOSE 8080
ENTRYPOINT ["/service"]
