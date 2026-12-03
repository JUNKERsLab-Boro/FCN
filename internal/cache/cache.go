// Package cache implements a byte-bounded LRU of chunks keyed by their hash.
package cache

import (
	"container/list"
	"sync"

	"fcn/internal/chunk"
)

type entry struct {
	key chunk.Hash
	val []byte
}

// Cache is a byte-bounded LRU. It is safe for concurrent use. Stored slices
// must not be modified by the caller after Put.
type Cache struct {
	mu        sync.Mutex
	capBytes  int64
	usedBytes int64
	ll        *list.List
	items     map[chunk.Hash]*list.Element
	evictions uint64
}

// New returns an empty cache that holds at most capBytes bytes of chunk data.
func New(capBytes int64) *Cache {
	return &Cache{
		capBytes: capBytes,
		ll:       list.New(),
		items:    make(map[chunk.Hash]*list.Element),
	}
}

// Get returns the chunk for k and marks it most recently used.
func (c *Cache) Get(k chunk.Hash) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[k]
	if !ok {
		return nil, false
	}
	c.ll.MoveToFront(el)
	return el.Value.(*entry).val, true
}

// Put stores v under k, evicting least recently used chunks as needed.
// Chunks larger than the whole cache are not stored.
func (c *Cache) Put(k chunk.Hash, v []byte) {
	size := int64(len(v))
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[k]; ok {
		c.ll.MoveToFront(el)
		return
	}
	if size > c.capBytes {
		return
	}
	for c.usedBytes+size > c.capBytes {
		back := c.ll.Back()
		e := back.Value.(*entry)
		c.ll.Remove(back)
		delete(c.items, e.key)
		c.usedBytes -= int64(len(e.val))
		c.evictions++
	}
	c.items[k] = c.ll.PushFront(&entry{key: k, val: v})
	c.usedBytes += size
}

// Stats reports the current number of entries, stored bytes and total evictions.
func (c *Cache) Stats() (entries int, bytes int64, evictions uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items), c.usedBytes, c.evictions
}
