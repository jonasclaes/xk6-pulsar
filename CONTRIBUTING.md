# Contributing to xk6-pulsar

Thank you for your interest in contributing!

## Getting started

1. Fork and clone the repository:
   ```bash
   git clone https://github.com/jonasclaes/xk6-pulsar.git
   cd xk6-pulsar
   ```
2. Create a feature branch: `git checkout -b feature/my-feature`

## Development setup

- Go 1.26.4+
- xk6: `go install go.k6.io/xk6/cmd/xk6@latest`
- Dependencies: `go mod download`

Build locally:
```bash
xk6 build --with github.com/jonasclaes/xk6-pulsar=.
```

## Making changes

- Follow standard Go conventions; run `gofmt` before committing.
- Add or update tests for every change.
- Run the full test suite before opening a PR:
  ```bash
  go test -v -race ./...
  ```

## Submitting a pull request

1. Commit with a clear message, e.g. `feat: add JWT authentication support`.
2. Push your branch and open a PR against `main`.
3. The PR description should explain *what* and *why*; include test results.
4. One approval is required before merge.

## Reporting bugs

Please include:
- Go version (`go version`)
- xk6-pulsar version or commit SHA
- Pulsar broker version
- Steps to reproduce, expected vs. actual behaviour, and any error logs.

## License

By contributing you agree that your contributions will be licensed under the Apache License 2.0.
