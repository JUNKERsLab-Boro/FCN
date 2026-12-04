// Package config loads the FCN YAML configuration.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"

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
	Mode       string `yaml:"mode"`        // v4 | v3 | fcn (legacy v2) | raw (legacy v2, no cache)
	ChunkSize  int    `yaml:"chunk_size"`  // v2: chunk bytes or CDC average; v3/v4: CDC average of gateway->origin
	Chunking   string `yaml:"chunking"`    // v2 only: fixed | cdc
	CacheBytes int64  `yaml:"cache_bytes"` // per-direction cache capacity
	Window     int    `yaml:"window"`      // v2 only: max unacknowledged references

	V3 `yaml:",inline"`
}

// V3 holds the v3/v4 settings shared by both sections. Zero means default.
type V3 struct {
	CompressLevel *int   `yaml:"compress_level"` // 0 = off, 1..9 (default 9 for v3, 7 for v4)
	StreamWindow  int    `yaml:"stream_window"`  // bytes each stream may have in flight toward this end (default 256 KiB)
	MaxStreams    int    `yaml:"max_streams"`    // concurrent connections per tunnel (default 256)
	AuthKeyFile   string `yaml:"auth_key_file"`  // file holding a shared secret; both ends must match

	// v4 only.
	Framing     string `yaml:"framing"`      // auto (Minecraft packets, CDC fallback; default) | cdc
	MinChunk    int    `yaml:"min_chunk"`    // auto framing: packets at least this long are cached (default 128)
	NoCache     bool   `yaml:"no_cache"`     // v4, benchmarks only: never cache or send references
	CacheResume *bool  `yaml:"cache_resume"` // keep caches for the next tunnel (default true)
}

// Origin runs at home, next to the Minecraft server.
type Origin struct {
	Listen     string `yaml:"listen"`      // tunnel address, reachable over WireGuard
	TargetAddr string `yaml:"target_addr"` // local Minecraft server address
	CacheBytes int64  `yaml:"cache_bytes"` // per-direction cache capacity (v3: the maximum the gateway may ask for)
	ChunkSize  int    `yaml:"chunk_size"`  // v3: CDC average of origin->gateway (default 4096)
	DisableV2  bool   `yaml:"disable_v2"`  // reject legacy v2 gateways
	DisableV3  bool   `yaml:"disable_v3"`  // reject v3 gateways

	V3 `yaml:",inline"`
}

// Compress returns the v3 deflate level (default 9).
func (v V3) Compress() int {
	if v.CompressLevel == nil {
		return 9
	}
	return *v.CompressLevel
}

// CompressV4 returns the v4 deflate level (default 7: the cheapest Go
// level that uses history for tiny inputs).
func (v V3) CompressV4() int {
	if v.CompressLevel == nil {
		return 7
	}
	return *v.CompressLevel
}

// Resume reports whether v4 caches are kept across tunnels (default true).
func (v V3) Resume() bool { return v.CacheResume == nil || *v.CacheResume }

// AuthKey reads the shared secret, or returns nil if none is configured.
func (v V3) AuthKey() ([]byte, error) {
	if v.AuthKeyFile == "" {
		return nil, nil
	}
	b, err := os.ReadFile(v.AuthKeyFile)
	if err != nil {
		return nil, fmt.Errorf("auth_key_file: %w", err)
	}
	k := strings.TrimSpace(string(b))
	if len(k) < 16 {
		return nil, errors.New("auth_key_file: key must be at least 16 characters")
	}
	return []byte(k), nil
}

func (v V3) validate(section string) error {
	if c := v.Compress(); c < 0 || c > 9 {
		return fmt.Errorf("%s.compress_level must be 0..9", section)
	}
	if v.StreamWindow != 0 && (v.StreamWindow < 256<<10 || v.StreamWindow > 64<<20) {
		return fmt.Errorf("%s.stream_window must be 262144..67108864", section)
	}
	if v.MaxStreams < 0 || v.MaxStreams > 65536 {
		return fmt.Errorf("%s.max_streams must be 0..65536", section)
	}
	if v.Framing != "" && v.Framing != "auto" && v.Framing != "cdc" {
		return fmt.Errorf("%s.framing must be auto or cdc, got %q", section, v.Framing)
	}
	if v.MinChunk < 0 || v.MinChunk > 65536 {
		return fmt.Errorf("%s.min_chunk must be 0..65536", section)
	}
	return nil
}

func validV3Avg(section string, n int) error {
	if n == 0 {
		return nil
	}
	if n < 256 || n > 16384 || n&(n-1) != 0 {
		return fmt.Errorf("%s.chunk_size for v3/v4 must be a power of two in 256..16384, got %d", section, n)
	}
	return nil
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
	case "v3", "v4":
		if g.CacheBytes < 0 {
			return errors.New("gateway.cache_bytes must not be negative")
		}
		if err := validV3Avg("gateway", g.ChunkSize); err != nil {
			return err
		}
		return g.V3.validate("gateway")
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
		return fmt.Errorf("gateway.mode must be v4, v3, fcn or raw, got %q", g.Mode)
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
	if err := validV3Avg("origin", o.ChunkSize); err != nil {
		return err
	}
	return o.V3.validate("origin")
}
