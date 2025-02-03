# Build stage
FROM golang:1.23-alpine AS builder

RUN apk add --no-cache git

WORKDIR /src

# Cache dependencies
COPY go.mod go.sum ./
RUN go mod download

# Build
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -ldflags="-s -w" -o /sec-operator ./cmd/operator/

# Runtime stage
FROM gcr.io/distroless/static:nonroot

COPY --from=builder /sec-operator /sec-operator

EXPOSE 8080 8081

USER nonroot:nonroot

ENTRYPOINT ["/sec-operator"]
