// Package repository defines the storage-agnostic persistence interfaces
// consumed by the Control Plane HTTP handlers and services.
package repository

import (
	"context"
	"time"
)

// DBHealth captures the live connectivity status of the control-plane database.
type DBHealth struct {
	Driver            string  `json:"driver"`
	Connected         bool    `json:"connected"`
	LatencyMS         float64 `json:"latency_ms"`
	MigrationsApplied int     `json:"migrations_applied"`
}

// SystemRepository provides system-level health and schema inspection.
// Domain-specific repositories (Organizations, Projects, Clusters, Nodes, Users)
// will be added alongside their respective phases (Phases 2–5).
type SystemRepository interface {
	HealthCheck(ctx context.Context) (DBHealth, error)
}

// Clock abstracts time for deterministic testing.
type Clock interface {
	Now() time.Time
}
