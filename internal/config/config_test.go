package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSampleConfigIsValid(t *testing.T) {
	f, err := Load("../../config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Gateway.Validate(); err != nil {
		t.Fatalf("gateway: %v", err)
	}
	if err := f.Origin.Validate(); err != nil {
		t.Fatalf("origin: %v", err)
	}
	if f.Gateway.Mode != "v4" || f.Gateway.CompressV4() != 7 || f.Origin.ChunkSize != 4096 || !f.Origin.Resume() || f.Gateway.Framing != "auto" {
		t.Fatalf("unexpected sample values: %+v", f)
	}
}

func TestV3Validation(t *testing.T) {
	ok := Gateway{Listen: "a", OriginAddr: "b", Mode: "v3", ChunkSize: 4096}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	bad := []Gateway{
		{Listen: "a", OriginAddr: "b", Mode: "v3", ChunkSize: 3000},
		{Listen: "a", OriginAddr: "b", Mode: "v3", ChunkSize: 65536},
		{Listen: "a", OriginAddr: "b", Mode: "v3", V3: V3{StreamWindow: 1000}},
		{Listen: "a", OriginAddr: "b", Mode: "v3", V3: V3{CompressLevel: intp(10)}},
		{Listen: "a", OriginAddr: "b", Mode: "v5"},
		{Listen: "a", OriginAddr: "b", Mode: "v4", V3: V3{Framing: "packets"}},
		{Listen: "a", OriginAddr: "b", Mode: "v4", V3: V3{MinChunk: -1}},
	}
	for i, g := range bad {
		if err := g.Validate(); err == nil {
			t.Errorf("case %d accepted: %+v", i, g)
		}
	}
	v4 := Gateway{Listen: "a", OriginAddr: "b", Mode: "v4", V3: V3{Framing: "cdc", MinChunk: 256}}
	if err := v4.Validate(); err != nil || v4.CompressV4() != 7 || !v4.Resume() {
		t.Fatalf("v4 defaults: %v", err)
	}
	off := Gateway{Listen: "a", OriginAddr: "b", Mode: "v3", V3: V3{CompressLevel: intp(0)}}
	if err := off.Validate(); err != nil || off.Compress() != 0 {
		t.Fatalf("compress_level 0 must mean off: %v", err)
	}
}

func TestAuthKeyFile(t *testing.T) {
	dir := t.TempDir()
	short := filepath.Join(dir, "short")
	os.WriteFile(short, []byte("tiny\n"), 0o600)
	if _, err := (V3{AuthKeyFile: short}).AuthKey(); err == nil {
		t.Fatal("short key accepted")
	}
	good := filepath.Join(dir, "good")
	os.WriteFile(good, []byte("  a-long-enough-secret-value \n"), 0o600)
	k, err := (V3{AuthKeyFile: good}).AuthKey()
	if err != nil || string(k) != "a-long-enough-secret-value" {
		t.Fatalf("got %q, %v", k, err)
	}
	if k, err := (V3{}).AuthKey(); k != nil || err != nil {
		t.Fatal("no file must mean no key")
	}
}

func intp(v int) *int { return &v }

// A config written for v2 (main before v3) must still load and validate,
// and keep selecting the v2 relay.
func TestV2ConfigStillValid(t *testing.T) {
	f, err := Load("testdata/v2_config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Gateway.Validate(); err != nil {
		t.Fatalf("gateway: %v", err)
	}
	if err := f.Origin.Validate(); err != nil {
		t.Fatalf("origin: %v", err)
	}
	if f.Gateway.Mode != "fcn" || f.Origin.DisableV2 {
		t.Fatalf("v2 config changed meaning: %+v", f)
	}
}

// A config written for v3 (main before v4) must still load and validate,
// keep selecting v3 with its compression default, and leave v3 enabled.
func TestV3ConfigStillValid(t *testing.T) {
	f, err := Load("testdata/v3_config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Gateway.Validate(); err != nil {
		t.Fatalf("gateway: %v", err)
	}
	if err := f.Origin.Validate(); err != nil {
		t.Fatalf("origin: %v", err)
	}
	if f.Gateway.Mode != "v3" || f.Gateway.Compress() != 9 || f.Origin.DisableV3 || f.Origin.DisableV2 {
		t.Fatalf("v3 config changed meaning: %+v", f)
	}
}
