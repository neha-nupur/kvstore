// Package config is intentionally empty.
//
// This directory predates the design decision recorded in PLAN.md section
// 6.6. cmd/kvnode's flags and cmd/kvgateway's flags already constitute a
// complete, explicit, flag-validated configuration surface for each binary,
// and the two binaries need genuinely different flag sets (one cluster
// member versus a router in front of many shards). A shared config package
// today would hold flag-parsing helpers with no real reuse between them.
//
// If a config file (as opposed to command-line flags), for example a
// "-config cluster.yaml" flag, becomes a real requirement later, that is
// the moment to introduce a concrete, tested schema here. Until then this
// file exists only so the directory is not empty and unexplained.
package config
