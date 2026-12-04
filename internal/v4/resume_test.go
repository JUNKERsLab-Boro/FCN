package v4

import (
	"bytes"
	"io"
	"math/rand"
	"net"
	"sync"
	"testing"
	"time"
)

// cutProxy forwards gateway<->origin connections. cut closes the gateway
// side only and stops forwarding, so the origin keeps a half-open tunnel,
// as after a link failure it has not noticed yet.
type cutProxy struct {
	ln     net.Listener
	mu     sync.Mutex
	gwSide []net.Conn
	held   []net.Conn
}

func newCutProxy(t *testing.T, target string) *cutProxy {
	p := &cutProxy{ln: listen(t)}
	t.Cleanup(func() {
		p.ln.Close()
		p.mu.Lock()
		for _, c := range append(p.gwSide, p.held...) {
			c.Close()
		}
		p.mu.Unlock()
	})
	go func() {
		for {
			a, err := p.ln.Accept()
			if err != nil {
				return
			}
			b, err := net.Dial("tcp", target)
			if err != nil {
				a.Close()
				continue
			}
			p.mu.Lock()
			p.gwSide = append(p.gwSide, a)
			p.held = append(p.held, b)
			p.mu.Unlock()
			go io.Copy(b, a)
			go io.Copy(a, b)
		}
	}()
	return p
}

// cut breaks the gateway side of every proxied connection. The origin side
// stays open (its reads just see no more data).
func (p *cutProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.gwSide {
		c.(*net.TCPConn).SetLinger(0)
		c.Close()
	}
	p.gwSide = nil
}

func resumeHarness(t *testing.T) (*harness, *cutProxy, *CacheStore) {
	dial, _ := echoServer(t)
	o := defaultOpts(dial)
	store := &CacheStore{}
	o.orCfg.Cache = store
	h := newHarness(t, o)
	p := newCutProxy(t, h.originLn.Addr().String())
	h.gateway.mu.Lock() // Serve is already running
	h.gateway.OriginAddr = p.ln.Addr().String()
	h.gateway.mu.Unlock()
	return h, p, store
}

// After a link failure the next tunnel continues with the same caches:
// data sent before the failure crosses the new tunnel as references.
func TestCacheResumesAfterLinkLoss(t *testing.T) {
	h, p, store := resumeHarness(t)
	data := randData(30, 600<<10)
	c := h.dial()
	if got := roundTrip(t, c, data, rand.New(rand.NewSource(31)), false); !bytes.Equal(got, data) {
		t.Fatal("first pass: mismatch")
	}
	c.Close()
	first, _ := h.gateway.Tunnel()
	waitFor(t, "streams to finish", func() bool { return first.NumStreams() == 0 })
	time.Sleep(50 * time.Millisecond) // let the last frames settle

	p.cut()
	<-first.Done()
	time.Sleep(retryDelay)

	c2 := h.dial()
	defer c2.Close()
	if got := roundTrip(t, c2, data, rand.New(rand.NewSource(32)), false); !bytes.Equal(got, data) {
		t.Fatal("after resume: mismatch")
	}
	second, _ := h.gateway.Tunnel()
	if second == first || !second.Resumed() {
		t.Fatalf("second tunnel resumed=%v (same=%v)", second.Resumed(), second == first)
	}
	if store.Resumes() != 1 {
		t.Fatalf("origin resumes = %d", store.Resumes())
	}
	st := second.Stats()
	t.Logf("resumed tunnel: %s", st.Describe())
	if st.RefBytes < uint64(len(data))*9/10 {
		t.Fatalf("resumed tunnel sent only %d of %d bytes as references", st.RefBytes, len(data))
	}
}

// A mirror that differs (here: one extra operation on one side) is never
// resumed; both ends start empty.
func TestCacheResumeRefusesMismatch(t *testing.T) {
	h, p, store := resumeHarness(t)
	data := randData(33, 300<<10)
	c := h.dial()
	roundTrip(t, c, data, rand.New(rand.NewSource(34)), false)
	c.Close()
	first, _ := h.gateway.Tunnel()
	waitFor(t, "streams to finish", func() bool { return first.NumStreams() == 0 })
	time.Sleep(50 * time.Millisecond)
	p.cut()
	<-first.Done()
	<-first.retained
	// Diverge the gateway's kept copy of the up mirror.
	h.gateway.store.mu.Lock()
	kept := h.gateway.store.kept
	h.gateway.store.mu.Unlock()
	if kept == nil {
		t.Fatal("gateway kept no cache")
	}
	kept.send.register([]byte("only on the gateway"), false)
	time.Sleep(retryDelay)

	c2 := h.dial()
	defer c2.Close()
	if got := roundTrip(t, c2, data, rand.New(rand.NewSource(35)), false); !bytes.Equal(got, data) {
		t.Fatal("after refused resume: mismatch")
	}
	second, _ := h.gateway.Tunnel()
	if second.Resumed() || store.Resumes() != 0 {
		t.Fatalf("resumed a diverged cache (gateway %v, origin %d)", second.Resumed(), store.Resumes())
	}
}

// A gateway without kept state, or an origin without a store, simply
// starts fresh.
func TestNoResumeWithoutStore(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial)) // origin has no CacheStore
	c := h.dial()
	data := randData(36, 100<<10)
	roundTrip(t, c, data, rand.New(rand.NewSource(37)), false)
	c.Close()
	first, _ := h.gateway.Tunnel()
	h.origin().conn.Close()
	<-first.Done()
	time.Sleep(retryDelay)
	c2 := h.dial()
	defer c2.Close()
	if got := roundTrip(t, c2, data, rand.New(rand.NewSource(38)), false); !bytes.Equal(got, data) {
		t.Fatal("mismatch")
	}
	second, _ := h.gateway.Tunnel()
	if second.Resumed() {
		t.Fatal("resumed without an origin store")
	}
}
