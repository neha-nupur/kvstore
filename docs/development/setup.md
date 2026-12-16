# Developer Setup & Build Guide

## Prerequisites

- **Go:** 1.26+ (`go.mod`)
- **Node.js & npm:** Node 22+ (for `web/`)
- **Optional:** PostgreSQL 19 (enterprise Control Plane testing), Docker & Docker Compose, TLA+ Toolbox (`specs/`)

## Local Build

Build all four binaries:

```powershell
go build -o kvnode.exe ./cmd/kvnode
go build -o kvgateway.exe ./cmd/kvgateway
go build -o kvctl.exe ./cmd/kvctl
go build -o kvcontrol.exe ./cmd/kvcontrol
```

Install frontend dependencies and run typecheck/build:

```powershell
cd web
npm install
npm run typecheck
npm run build
```

## Static Analysis & Verification

```powershell
go vet ./...
go test -count=1 ./...
```

On Linux with CGO enabled:

```bash
CGO_ENABLED=1 go test -race -count=1 ./...
```

To run PostgreSQL migration and repository integration checks against a dedicated isolated test database:

```bash
export KVCONTROL_TEST_POSTGRES_DSN="postgres://kvstore:password@localhost:5432/kvcontrol_test?sslmode=disable"
go test -count=1 ./internal/controlplane/...
```
