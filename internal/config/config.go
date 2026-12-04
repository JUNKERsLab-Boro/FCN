// Package config loads the FCN YAML configuration.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// File is the top-level config.yaml. The gateway and origin read their own section.
type File struct {
	Gateway Gateway `yaml:"gateway"`
	Origin  Origin  `yaml:"origin"`
}

// Gateway runs on the VPS.
type Gateway struct {
	Listen     string `yaml:"listen"`      // public address Minecraft clients connect to
	OriginAddr string `yaml:"origin_addr"` // origin tunnel address, reached over WireGuard
	Mode       string `yaml:"mode"`        // raw | fcn
	ChunkSize  int    `yaml:"chunk_size"`  // bytes per chunk, or CDC average (fcn only)
	Chunking   string `yaml:"chunking"`    // fixed | cdc (fcn only, default fixed)
	CacheBytes int64  `yaml:"cache_bytes"` // per-direction cache capacity (fcn only)
	Window     int    `yaml:"window"`      // max unacknowledged references (fcn only)
}

// Origin runs at home, next to the Minecraft server.
type Origin struct {
	Listen     string `yaml:"listen"`      // tunnel address, reachable over WireGuard
	TargetAddr string `yaml:"target_addr"` // local Minecraft server address
	CacheBytes int64  `yaml:"cache_bytes"` // per-direction cache capacity (fcn only)
}

// Load reads and parses path. Unknown keys are rejected.
func Load(path string) (File, error) {
	var f File
	b, err := os.ReadFile(path)
	if err != nil {
		return f, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return f, fmt.Errorf("parse %s: %w", path, err)
	}
	return f, nil
}

// Validate checks the gateway section.
func (g Gateway) Validate() error {
	if g.Listen == "" || g.OriginAddr == "" {
		return errors.New("gateway.listen and gateway.origin_addr are required")
	}
	switch g.Mode {
	case "raw":
	case "fcn":
		if g.ChunkSize <= 0 || g.ChunkSize > 4<<20 {
			return errors.New("gateway.chunk_size must be in 1..4194304")
		}
		if g.CacheBytes <= 0 {
			return errors.New("gateway.cache_bytes must be positive")
		}
		if g.Window < 0 {
			return errors.New("gateway.window must not be negative")
		}
		if g.Chunking != "" && g.Chunking != "fixed" && g.Chunking != "cdc" {
			return fmt.Errorf("gateway.chunking must be fixed or cdc, got %q", g.Chunking)
		}
	default:
		return fmt.Errorf("gateway.mode must be raw or fcn, got %q", g.Mode)
	}
	return nil
}

// Validate checks the origin section.
func (o Origin) Validate() error {
	if o.Listen == "" || o.TargetAddr == "" {
		return errors.New("origin.listen and origin.target_addr are required")
	}
	if o.CacheBytes < 0 {
		return errors.New("origin.cache_bytes must not be negative")
	}
	return nil
}
