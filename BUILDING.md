## Building xk6-pulsar

### Prerequisites

- **Go 1.26.4+** — https://golang.org/dl/
- **xk6** — `go install go.k6.io/xk6/cmd/xk6@latest`

No CGO is required; `pulsar-client-go` is a pure-Go implementation.

### Build from source

```bash
git clone https://github.com/jonasclaes/xk6-pulsar.git
cd xk6-pulsar
go mod download
xk6 build --with github.com/jonasclaes/xk6-pulsar=.
```

Verify:

```bash
./k6 version
```

### Build the latest published release

```bash
xk6 build --with github.com/jonasclaes/xk6-pulsar@latest
```

### Cross-platform builds

```bash
# Linux amd64
GOOS=linux GOARCH=amd64 xk6 build --with github.com/jonasclaes/xk6-pulsar@latest

# macOS arm64 (Apple Silicon)
GOOS=darwin GOARCH=arm64 xk6 build --with github.com/jonasclaes/xk6-pulsar@latest

# Windows amd64
GOOS=windows GOARCH=amd64 xk6 build --with github.com/jonasclaes/xk6-pulsar@latest
```

### Docker build

```bash
docker run --rm -u "$(id -u):$(id -g)" -v "${PWD}:/xk6" \
  grafana/xk6 build \
  --with github.com/jonasclaes/xk6-pulsar@latest
```

### Running tests

```bash
go test -v -race ./...
```

### Troubleshooting

| Problem                  | Fix                                                                                     |
| ------------------------ | --------------------------------------------------------------------------------------- |
| `xk6: command not found` | `go install go.k6.io/xk6/cmd/xk6@latest`; make sure `$(go env GOPATH)/bin` is on `PATH` |
| Module download errors   | `go mod tidy && go mod verify`                                                          |
| Stale module cache       | `go clean -modcache` then retry                                                         |
