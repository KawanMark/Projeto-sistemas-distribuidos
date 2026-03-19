FROM golang:1.23-alpine

WORKDIR /app
COPY go.mod server.go client.go ./
RUN go mod tidy && go build -o server server.go && go build -o client client.go
