FROM golang:1.25.0-alpine3.22

WORKDIR /src
COPY go.mod go.sum ./
COPY consumer-service/cmd/consumer/ ./consumer-service/cmd/consumer/
COPY consumer-service/internal/ ./consumer-service/internal/
RUN go build -o /consumer ./consumer-service/cmd/consumer

USER 65532:65532
ENTRYPOINT ["/consumer"]
