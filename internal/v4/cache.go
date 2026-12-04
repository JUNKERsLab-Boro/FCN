package v4

import (
	"bytes"
	"hash/crc32"
	"hash/maphash"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// entryOverhead is charged per entry on top of its data, so the byte bound
// also limits bookkeeping memory. Both ends must use the same value.
const entryOverhead = 96

type entry struct {
	id         uint64
	data       []byte
	sum        uint32 // CRC-32C of data, checked on every reference
	key        uint64 // local content hash (never sent)
	prev, next *entry // LRU list, head = most recent
	chain      *entry // next entry with the same key
}

// mirror is one direction's chunk cache. The sender and the receiver of a
// direction each hold one, and apply exactly the same sequence of operations
// (lookup has no side effects; touch and insert happen at the same points of
// the frame stream). Their contents, ids and evictions are therefore
// identical, and a chunk can be referenced by its id alone.
//
// Ids are assigned in insertion order starting at 1. On the wire a reference
// is the distance from the next id, which is small for recent chunks.
//
// mirror is not safe for concurrent use: the sender's mirror belongs to the
// tunnel writer, the receiver's to the tunnel reader.
type mirror struct {
	capBytes int64
	used     int64
	nextID   uint64
	byID     map[uint64]*entry
	byKey    map[uint64]*entry
	head     *entry
	tail     *entry
	seed     maphash.Seed

	inserts, evictions uint64

	// ops and digest summarise every state change (insert and touch) in
	// order. Both ends of a direction apply the same operations, so equal
	// values mean equal mirrors; a resumed tunnel relies on that.
	ops, digest uint64
}

// note folds one operation into the digest.
func (m *mirror) note(kind, id uint64, sum uint32) {
	m.ops++
	x := kind<<62 ^ id<<32 ^ uint64(sum)
	m.digest = (m.digest ^ x) * 0x100000001b3
	m.digest ^= m.digest >> 29
}

func newMirror(capBytes int64) *mirror {
	return &mirror{
		capBytes: capBytes,
		nextID:   1,
		byID:     make(map[uint64]*entry),
		byKey:    make(map[uint64]*entry),
		seed:     maphash.MakeSeed(),
	}
}

func (m *mirror) hash(p []byte) uint64 { return maphash.Bytes(m.seed, p) }

// lookup finds an entry with exactly the content p. It has no side effects.
func (m *mirror) lookup(p []byte, key uint64) *entry {
	for e := m.byKey[key]; e != nil; e = e.chain {
		if bytes.Equal(e.data, p) {
			return e
		}
	}
	return nil
}

func (m *mirror) get(id uint64) *entry { return m.byID[id] }

// touch marks e most recently used.
func (m *mirror) touch(e *entry) {
	m.note(1, e.id, e.sum)
	if m.head == e {
		return
	}
	m.unlink(e)
	m.pushFront(e)
}

// insert adds data (which the mirror now owns) and evicts least recently
// used entries until the byte bound holds. A chunk that cannot fit at all
// is not inserted and gets no id; both ends skip it the same way.
func (m *mirror) insert(data []byte, key uint64) *entry {
	size := int64(len(data)) + entryOverhead
	if size > m.capBytes {
		return nil
	}
	for m.used+size > m.capBytes {
		m.evict(m.tail)
	}
	e := &entry{id: m.nextID, data: data, sum: crc32.Checksum(data, castagnoli), key: key}
	m.nextID++
	m.byID[e.id] = e
	e.chain = m.byKey[key]
	m.byKey[key] = e
	m.pushFront(e)
	m.used += size
	m.inserts++
	m.note(2, e.id, e.sum)
	return e
}

// register is the operation both ends apply when a chunk completes:
// touch the existing copy, or insert a new one. If shared, data belongs to
// a larger buffer and is copied before the mirror keeps it.
func (m *mirror) register(data []byte, shared bool) {
	key := m.hash(data)
	if e := m.lookup(data, key); e != nil {
		m.touch(e)
		return
	}
	if shared {
		data = append([]byte(nil), data...)
	}
	m.insert(data, key)
}

func (m *mirror) evict(e *entry) {
	m.unlink(e)
	delete(m.byID, e.id)
	// Remove e from its key chain.
	if p := m.byKey[e.key]; p == e {
		if e.chain == nil {
			delete(m.byKey, e.key)
		} else {
			m.byKey[e.key] = e.chain
		}
	} else {
		for p != nil && p.chain != e {
			p = p.chain
		}
		if p != nil {
			p.chain = e.chain
		}
	}
	m.used -= int64(len(e.data)) + entryOverhead
	m.evictions++
}

func (m *mirror) unlink(e *entry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		m.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		m.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

func (m *mirror) pushFront(e *entry) {
	e.next = m.head
	if m.head != nil {
		m.head.prev = e
	}
	m.head = e
	if m.tail == nil {
		m.tail = e
	}
}

// runCheck is the check value of a REF run: CRC-32C over the per-chunk sums.
func runCheck(sums []uint32) uint32 {
	var b [4]byte
	var c uint32
	for _, s := range sums {
		b[0], b[1], b[2], b[3] = byte(s>>24), byte(s>>16), byte(s>>8), byte(s)
		c = crc32.Update(c, castagnoli, b[:])
	}
	return c
}
