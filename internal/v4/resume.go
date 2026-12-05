package v4

import (
	"encoding/binary"
	"errors"
	"sync"
	"time"
)

// Cache resume. A tunnel that ends (link failure, origin or gateway
// restart of the tunnel) normally loses both mirrors, and every chunk has to
// be sent again. With a CacheStore each end keeps the mirrors of its last
// tunnel. The next tunnel between the same pair continues with them if, and
// only if, both ends prove they hold identical state: the same epoch (a
// random id chosen when the cache was created) and, for each direction, the
// same operation count and digest. Anything else, such as frames that were
// in flight when the link broke, gives a mismatch and a fresh, empty cache.
//
// The decision is made after authentication, and the kept state is handed
// only to the tunnel that claims it, so cache contents never cross to a
// different peer.

const epochLen = 16

// replaceWait bounds how long a new tunnel waits for the old tunnel with
// the same epoch to stop and give up its mirrors.
const replaceWait = 3 * time.Second

var errReplaced = errors.New("fcn4: tunnel replaced by a new one from the same gateway")

// cacheState is one end's pair of mirrors, from that end's point of view.
type cacheState struct {
	epoch      [epochLen]byte
	send, recv *mirror
}

// request is the gateway's resume request (message 3).
func (st *cacheState) request(r role) map[uint64]uint64 {
	up, down := st.send, st.recv
	if r == roleOrigin {
		up, down = st.recv, st.send
	}
	return map[uint64]uint64{
		pEpochHi:    binary.BigEndian.Uint64(st.epoch[:8]),
		pEpochLo:    binary.BigEndian.Uint64(st.epoch[8:]),
		pUpOps:      up.ops,
		pUpDigest:   up.digest,
		pDownOps:    down.ops,
		pDownDigest: down.digest,
	}
}

func epochOf(kv map[uint64]uint64) [epochLen]byte {
	var e [epochLen]byte
	binary.BigEndian.PutUint64(e[:8], kv[pEpochHi])
	binary.BigEndian.PutUint64(e[8:], kv[pEpochLo])
	return e
}

// CacheStore keeps the mirrors of ended tunnels for the next tunnel. One
// store belongs to one endpoint (a gateway, or an origin process) and is
// shared by its tunnels through Config.Cache. It holds at most one state,
// so it never uses more memory than one live tunnel's caches.
type CacheStore struct {
	mu      sync.Mutex
	kept    *cacheState
	live    map[[epochLen]byte]*Tunnel
	resumes uint64
}

// Resumes counts tunnels that continued with kept mirrors.
func (cs *CacheStore) Resumes() uint64 {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.resumes
}

func (cs *CacheStore) register(t *Tunnel) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.live == nil {
		cs.live = make(map[[epochLen]byte]*Tunnel)
	}
	cs.live[t.epoch] = t
}

// keep stores the mirrors of a tunnel whose loops have stopped.
func (cs *CacheStore) keep(t *Tunnel) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.live[t.epoch] == t {
		delete(cs.live, t.epoch)
	}
	cs.kept = &cacheState{epoch: t.epoch, send: t.sendMirror, recv: t.recvMirror}
}

// take removes and returns the kept state (gateway side).
func (cs *CacheStore) take() *cacheState {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	st := cs.kept
	cs.kept = nil
	return st
}

// putBack returns state taken for a tunnel that never started (failed
// handshake), unless a newer state was kept meanwhile.
func (cs *CacheStore) putBack(st *cacheState) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.kept == nil {
		cs.kept = st
	}
}

// claim (origin side) returns the kept state if the gateway's request
// proves the same state, else nil. A live tunnel with the requested epoch
// is the gateway's previous tunnel, which the gateway has already given up
// on (the origin may not have noticed yet): it is stopped first so that its
// mirrors can be compared.
func (cs *CacheStore) claim(req map[uint64]uint64, p Params) *cacheState {
	if _, ok := req[pEpochHi]; !ok {
		return nil
	}
	epoch := epochOf(req)
	cs.mu.Lock()
	old := cs.live[epoch]
	cs.mu.Unlock()
	if old != nil {
		old.fail(errReplaced)
		select {
		case <-old.retained:
		case <-time.After(replaceWait):
			return nil
		}
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	st := cs.kept
	if st == nil || st.epoch != epoch {
		return nil
	}
	cs.kept = nil // used now or never: a mismatch means it is stale
	if st.recv.ops != req[pUpOps] || st.recv.digest != req[pUpDigest] ||
		st.send.ops != req[pDownOps] || st.send.digest != req[pDownDigest] ||
		st.recv.capBytes != p.CacheUp || st.send.capBytes != p.CacheDown {
		return nil
	}
	cs.resumes++
	return st
}
