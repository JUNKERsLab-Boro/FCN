package cache

import (
	"testing"

	"fcn/internal/chunk"
)

func key(b byte) chunk.Hash {
	return chunk.Sum([]byte{b})
}

func TestLRUEvictsLeastRecentlyUsed(t *testing.T) {
	c := New(30)
	c.Put(key(1), make([]byte, 10))
	c.Put(key(2), make([]byte, 10))
	c.Put(key(3), make([]byte, 10))
	// Touch 1 so that 2 becomes the least recently used entry.
	if _, ok := c.Get(key(1)); !ok {
		t.Fatal("key 1 should be present")
	}
	c.Put(key(4), make([]byte, 10))
	if _, ok := c.Get(key(2)); ok {
		t.Fatal("key 2 should have been evicted")
	}
	for _, k := range []byte{1, 3, 4} {
		if _, ok := c.Get(key(k)); !ok {
			t.Fatalf("key %d should be present", k)
		}
	}
	entries, bytes, evictions := c.Stats()
	if entries != 3 || bytes != 30 || evictions != 1 {
		t.Fatalf("stats: entries=%d bytes=%d evictions=%d", entries, bytes, evictions)
	}
}

func TestOversizedChunkNotStored(t *testing.T) {
	c := New(8)
	c.Put(key(1), make([]byte, 9))
	if entries, _, _ := c.Stats(); entries != 0 {
		t.Fatalf("oversized chunk stored, entries=%d", entries)
	}
}

func TestCapacityNeverExceeded(t *testing.T) {
	c := New(100)
	for i := 0; i < 1000; i++ {
		c.Put(chunk.Sum([]byte{byte(i), byte(i >> 8)}), make([]byte, 7))
		if _, b, _ := c.Stats(); b > 100 {
			t.Fatalf("cache exceeded capacity: %d", b)
		}
	}
}
