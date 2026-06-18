FROM golang:1.26.4-alpine AS builder

# Install dependencies
RUN apk add --no-cache git make bash

# Set working directory
WORKDIR /build

# Copy the source code
COPY . .

# Build xk6
RUN go install go.k6.io/xk6/cmd/xk6@latest

# Build k6 with xk6-pulsar
RUN $GOPATH/bin/xk6 build --with github.com/jonasclaes/xk6-pulsar=.

# Final stage
FROM alpine:latest

RUN apk add --no-cache ca-certificates

# Copy the k6 binary from builder
COPY --from=builder /build/k6 /usr/local/bin/k6

ENTRYPOINT ["k6"]
