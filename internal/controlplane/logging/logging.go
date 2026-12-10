// Package logging provides structured JSON logging for the KVStore Enterprise
// Control Plane using Go's standard log/slog package.
package logging

import (
	"io"
	"log/slog"
	"os"
)

// New creates a structured JSON *slog.Logger at the requested level.
func New(level string, out io.Writer) *slog.Logger {
	if out == nil {
		out = os.Stdout
	}
	var lvl slog.Level
	switch level {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	handler := slog.NewJSONHandler(out, &slog.HandlerOptions{
		Level: lvl,
	})
	return slog.New(handler).With("service", "kvcontrol")
}
