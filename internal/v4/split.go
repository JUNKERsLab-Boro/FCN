package v4

// Segments: the sender divides each stream direction into segments. A
// segment is either a cached chunk (registered in the mirror on both ends,
// so a repeat can be sent as a reference) or plain bytes (sent as literals
// and never cached). Only the sender decides where segments end and what
// kind they are; the receiver learns it from frame flags. A splitting
// mistake therefore costs efficiency, never correctness.

type segKind uint8

const (
	segCache segKind = 1 << 0 // register as a chunk
	segRaw   segKind = 1 << 1 // incompressible: send without deflate
)

// cut ends a segment at stream offset end.
type cut struct {
	end  int64
	kind segKind
}

// splitter finds segment ends in a stream direction fed in arbitrary pieces.
type splitter interface {
	// scan appends the segment ends found in p, which starts at stream
	// offset off, and returns cuts.
	scan(p []byte, off int64, cuts []cut) []cut
	// tail is called after each scan. full reports whether the read filled
	// the buffer (more input is probably queued). It describes the bytes
	// after the last cut: hold reports whether they are an incomplete unit
	// worth waiting for, and kind is the segment kind they would have if
	// sent before completing.
	tail(full bool) (hold bool, kind segKind)
	// holdExpired tells the splitter that an incomplete tail had to be sent
	// early. Repeated expiries mean the framing guess is wrong.
	holdExpired()
}

// ---- generic CDC (v3 behaviour) ----

type cdcSplitter struct{ ck *chunker }

func (c *cdcSplitter) scan(p []byte, off int64, cuts []cut) []cut {
	pos := 0
	for {
		k := c.ck.next(p[pos:])
		if k < 0 {
			return cuts
		}
		pos += k
		cuts = append(cuts, cut{off + int64(pos), segCache})
	}
}

func (c *cdcSplitter) tail(bool) (bool, segKind) { return false, segCache }
func (c *cdcSplitter) holdExpired()              {}

// ---- Minecraft framing ----

// Minecraft (Java edition) frames every packet as VarInt(length) + payload,
// with or without protocol compression. With compression the payload is
// VarInt(dataLength) + data, where data is zlib when dataLength > 0.
//
// mcSplitter cuts at packet boundaries, so a packet that repeats an earlier
// one exactly (chunk data sent again on revisit or reconnect) becomes one
// cached chunk and is sent as a reference. Packets shorter than minChunk are
// plain: a reference would cost about as much as the compressed literal.
// zlib packets are marked raw: deflate cannot shrink them, and keeping them
// out of the deflate history leaves it to the compressible small packets.
// Packets whose content is not zlib are further cut by CDC from the packet
// start, so a packet that differs from an earlier one in a few bytes still
// shares most of its chunks.
//
// The splitter never changes bytes. If the stream does not look like
// Minecraft framing (another protocol, or an encrypted online-mode
// connection, whose framing is unreadable), it falls back to CDC for the
// rest of the stream.
type mcSplitter struct {
	upstream bool // client->server direction (gateway side)

	minChunk int
	avg      int
	ck       *chunker // CDC inside a non-zlib packet
	fb       *chunker // fallback CDC, nil while framing holds

	pos     int64 // stream offset of the next byte
	lastCut int64

	// Packet header being read.
	hdr      uint32
	hdrShift uint
	hdrLen   int
	pktStart int64

	// Current packet payload.
	remain  int  // payload bytes still to come; 0 = at a header
	big     bool // the packet is cached
	probe   [8]byte
	probeN  int
	zlib    int8 // -1 unknown, 0 no, 1 yes (big packets only)
	expired int  // hold expiries so far
	giveUp  bool // switch to fallback CDC at the next scan

	// Short reads (the peer's write ended) that ended on a packet boundary
	// and inside a packet, counted over the first alignProbe short reads
	// only. A framed sender writes whole packets, so at the start of a
	// connection (login, idle link) its short reads end on packet
	// boundaries; for other data they rarely do. Later, when the tunnel is
	// slower than the application, reads end anywhere, so they are not
	// evidence any more.
	aligned, misaligned int

	// Login inspection (see inspect).
	phase    loginPhase
	pkts     int    // packets inspected
	pkt      []byte // first inspectMax bytes of the current packet's payload
	pktTrunc bool
	maskEnd  int // during scan: index of the first cut after the login phase
}

// loginPhase tracks the start of a Minecraft connection.
//
// Upstream (client -> server, the gateway's sending side): every packet
// before Login Acknowledged belongs to the login (handshake, login start,
// Velocity's forwarding data with the player's profile and signature). They
// are never cached: they are player-specific and never repeat usefully.
//
// Online mode: after Encryption Response (upstream) or Encryption Request
// (downstream, the server's first packet) the rest of the connection is
// AES-encrypted, so no chunk can ever repeat. Caching it only evicts useful
// chunks (B8X4: thousands of useless inserts per encrypted join), so it is
// sent as plain, uncompressed literals.
type loginPhase uint8

const (
	phaseLogin     loginPhase = iota // inspecting the first packets
	phasePlay                        // normal splitting
	phaseEncrypted                   // nothing more is cached
)

const (
	inspectMax      = 2048    // payload bytes kept per inspected packet
	loginMaxPackets = 32      // upstream login inspection ends after this
	loginMaxBytes   = 1 << 20 // or after this many bytes
)

const (
	maxMCPacket  = 1<<21 - 1 // Minecraft's own limit (3-byte VarInt)
	maxHoldMiss  = 3         // hold expiries before giving up on framing
	alignProbe   = 16        // short reads judged for alignment
	mcChunkLimit = MaxChunk - 8
)

func newMCSplitter(avg, minChunk int) *mcSplitter {
	m := &mcSplitter{minChunk: minChunk, avg: avg, ck: newChunker(avg)}
	if m.ck.max > mcChunkLimit {
		m.ck.max = mcChunkLimit
	}
	return m
}

func (m *mcSplitter) fallback(cuts []cut) []cut {
	// Bytes since the last cut are an incomplete segment of unknown kind:
	// end it here as plain (it may be longer than a chunk may be).
	if m.pos > m.lastCut {
		cuts = append(cuts, cut{m.pos, 0})
		m.lastCut = m.pos
	}
	if m.phase == phaseLogin && m.upstream && m.pkts >= 1 {
		// A Minecraft login whose framing broke: encryption started with
		// a packet that was not recognized. Cache nothing more.
		m.setPhase(phaseEncrypted, cuts)
		return cuts
	}
	m.setPhase(phasePlay, cuts)
	m.fb = newChunker(m.avg)
	return cuts
}

// setPhase leaves the login phase; cuts made so far belong to the login.
func (m *mcSplitter) setPhase(p loginPhase, cuts []cut) {
	if m.phase == phaseLogin && p != phaseLogin {
		m.maskEnd = len(cuts)
		m.pkt = nil
	}
	m.phase = p
}

// inspect looks at a complete packet during the login phase.
func (m *mcSplitter) inspect(cuts []cut) {
	m.pkts++
	b := m.pkt
	next := phaseLogin
	if m.upstream {
		switch {
		case m.pkts == 1:
			if m.pktTrunc || !isLoginHandshake(b) {
				next = phasePlay // not a Minecraft login (or a status ping)
			}
		case !m.pktTrunc && isLoginAck(b):
			next = phasePlay
		case !m.pktTrunc && isEncryptionResponse(b):
			next = phaseEncrypted
		case m.pkts >= loginMaxPackets || m.pos >= loginMaxBytes:
			next = phasePlay
		}
	} else {
		next = phasePlay
		if !m.pktTrunc && isEncryptionRequest(b) {
			next = phaseEncrypted
		}
	}
	if next != phaseLogin {
		m.setPhase(next, cuts)
	}
}

// holdExpired: a well-framed sender writes whole packets, so an incomplete
// packet that stays incomplete is rare. After a few, the framing guess is
// taken to be wrong (for example an encrypted stream) and the stream uses
// CDC from then on, without holding.
func (m *mcSplitter) holdExpired() {
	if m.fb == nil {
		m.expired++
		if m.expired >= maxHoldMiss {
			m.giveUp = true
		}
	}
}

func (m *mcSplitter) tail(full bool) (bool, segKind) {
	if m.phase == phaseEncrypted {
		return false, segRaw
	}
	if m.fb != nil {
		return false, segCache
	}
	atBoundary := m.remain == 0 && m.hdrLen == 0
	if !full && m.aligned+m.misaligned < alignProbe {
		if atBoundary {
			m.aligned++
		} else {
			m.misaligned++
			if m.misaligned >= alignProbe/2 {
				m.giveUp = true // not framed this way
			}
		}
	}
	kind := segKind(0)
	if m.remain > 0 && m.big && !(m.phase == phaseLogin && m.upstream) {
		kind = segCache
	}
	if m.pos == m.lastCut || m.giveUp {
		return false, kind
	}
	// Hold an incomplete packet only once the stream has shown that it is
	// framed; until then the tail goes out as v3 would send it.
	trusted := m.aligned >= 2 && 4*m.misaligned <= m.aligned
	return trusted, kind
}

func (m *mcSplitter) scan(p []byte, off int64, cuts []cut) []cut {
	first := len(cuts)
	login := m.phase == phaseLogin && m.upstream
	m.maskEnd = -1
	cuts = m.scan0(p, off, cuts)
	if login {
		end := len(cuts)
		if m.maskEnd >= 0 {
			end = m.maskEnd
		}
		for k := first; k < end; k++ {
			cuts[k].kind &^= segCache
		}
	}
	return cuts
}

// encryptedRest ends the stream's bytes up to end as one plain, raw segment.
func (m *mcSplitter) encryptedRest(end int64, cuts []cut) []cut {
	m.pos = end
	if m.pos > m.lastCut {
		cuts = append(cuts, cut{m.pos, segRaw})
		m.lastCut = m.pos
	}
	return cuts
}

func (m *mcSplitter) scan0(p []byte, off int64, cuts []cut) []cut {
	m.pos = off
	if m.phase == phaseEncrypted {
		return m.encryptedRest(off+int64(len(p)), cuts)
	}
	if m.giveUp && m.fb == nil {
		cuts = m.fallback(cuts)
	}
	i := 0
	for i < len(p) {
		if m.phase == phaseEncrypted {
			return m.encryptedRest(off+int64(len(p)), cuts)
		}
		if m.fb != nil {
			for {
				k := m.fb.next(p[i:])
				if k < 0 {
					m.pos = off + int64(len(p))
					return cuts
				}
				i += k
				m.pos = off + int64(i)
				cuts = append(cuts, cut{m.pos, segCache})
				m.lastCut = m.pos
			}
		}
		if m.remain == 0 {
			// Packet header (VarInt length), possibly split across reads.
			b := p[i]
			if m.hdrLen == 0 {
				m.pktStart = off + int64(i)
			}
			i++
			m.pos = off + int64(i)
			m.hdr |= uint32(b&0x7f) << m.hdrShift
			m.hdrShift += 7
			m.hdrLen++
			if b&0x80 != 0 {
				if m.hdrLen >= 3 {
					cuts = m.fallback(cuts)
				}
				continue
			}
			l := int(m.hdr)
			hl := m.hdrLen
			m.hdr, m.hdrShift, m.hdrLen = 0, 0, 0
			if l == 0 || l > maxMCPacket {
				cuts = m.fallback(cuts)
				continue
			}
			m.remain = l
			if m.phase == phaseLogin {
				m.pkt, m.pktTrunc = m.pkt[:0], false
			}
			m.big = hl+l >= m.minChunk
			if m.big {
				if m.pktStart > m.lastCut {
					cuts = append(cuts, cut{m.pktStart, 0})
					m.lastCut = m.pktStart
				}
				m.probeN = 0
				m.zlib = -1
				m.ck.n, m.ck.h = 0, 0
			}
			continue
		}
		n := min2(m.remain, len(p)-i)
		seg := p[i : i+n]
		if m.phase == phaseLogin {
			room := inspectMax - len(m.pkt)
			if len(seg) > room {
				m.pktTrunc = true
			}
			m.pkt = append(m.pkt, seg[:min2(room, len(seg))]...)
		}
		if m.big {
			cuts = m.payload(seg, off+int64(i), cuts)
		}
		i += n
		m.remain -= n
		m.pos = off + int64(i)
		if m.remain == 0 {
			if m.big && m.pos > m.lastCut {
				k := segCache
				if m.zlib == 1 {
					k |= segRaw
				}
				cuts = append(cuts, cut{m.pos, k})
				m.lastCut = m.pos
			}
			m.big = false
			if m.phase == phaseLogin {
				m.inspect(cuts)
				if m.phase == phaseEncrypted && m.pos > m.lastCut {
					// The packet that starts encryption ends a segment.
					cuts = append(cuts, cut{m.pos, 0})
					m.lastCut = m.pos
					m.maskEnd = len(cuts)
				}
			}
		}
	}
	// Complete small packets at the end of the read go out now; only the
	// packet still incomplete (if any) is held.
	if m.fb == nil {
		end := m.pos
		if m.remain > 0 || m.hdrLen > 0 {
			end = m.pktStart
		}
		if !m.big && end > m.lastCut {
			cuts = append(cuts, cut{end, 0})
			m.lastCut = end
		}
	}
	return cuts
}

// payload handles payload bytes of a cached packet starting at offset off.
func (m *mcSplitter) payload(p []byte, off int64, cuts []cut) []cut {
	i := 0
	if m.zlib < 0 {
		// Classify from the first payload bytes: VarInt dataLength, then a
		// zlib header (CMF 0x78, FCHECK multiple of 31) and a plausible
		// size (zlib output is never much larger than its input).
		for i < len(p) && m.probeN < len(m.probe) {
			m.probe[m.probeN] = p[i]
			m.probeN++
			i++
		}
		if m.probeN < len(m.probe) && m.remain > len(p) {
			// Not enough bytes yet. CDC cannot cut this early (min > 8).
			m.ck.next(p)
			return cuts
		}
		m.zlib = 0
		if dl, k := uvarint32(m.probe[:m.probeN]); k > 0 && k+2 <= m.probeN && dl > 0 {
			cmf, flg := m.probe[k], m.probe[k+1]
			if cmf == 0x78 && (uint16(cmf)<<8|uint16(flg))%31 == 0 {
				m.zlib = 1
			}
		}
		i = 0 // the probed bytes of p still go through CDC or the size limit
	}
	if m.zlib == 1 {
		// Whole packet is one chunk, split only at the chunk size limit.
		for {
			room := mcChunkLimit - int(off+int64(i)-m.lastCut)
			if len(p)-i < room {
				return cuts
			}
			i += room
			e := off + int64(i)
			cuts = append(cuts, cut{e, segCache | segRaw})
			m.lastCut = e
		}
	}
	for {
		k := m.ck.next(p[i:])
		if k < 0 {
			return cuts
		}
		i += k
		e := off + int64(i)
		cuts = append(cuts, cut{e, segCache})
		m.lastCut = e
	}
}

func uvarint32(b []byte) (uint32, int) {
	var v uint32
	for i := 0; i < len(b) && i < 5; i++ {
		v |= uint32(b[i]&0x7f) << (7 * i)
		if b[i]&0x80 == 0 {
			return v, i + 1
		}
	}
	return 0, 0
}

// ---- Minecraft login packets (uncompressed: before Set Compression) ----

// mcReader reads Minecraft fields from a packet payload.
type mcReader struct {
	b   []byte
	bad bool
}

func (r *mcReader) varint() int {
	if r.bad {
		return 0
	}
	v, n := uvarint32(r.b)
	if n == 0 || v > 1<<21 {
		r.bad = true
		return 0
	}
	r.b = r.b[n:]
	return int(v)
}

func (r *mcReader) bytes(n int) []byte {
	if r.bad || n < 0 || n > len(r.b) {
		r.bad = true
		return nil
	}
	p := r.b[:n]
	r.b = r.b[n:]
	return p
}

// isLoginHandshake: Handshake (id 0x00): protocol version, server address
// (a string; BungeeCord-style forwarding makes it long), port, next state 2
// (login) or 3 (transfer).
func isLoginHandshake(b []byte) bool {
	r := mcReader{b: b}
	if r.varint() != 0x00 {
		return false
	}
	r.varint()
	if n := r.varint(); n > 32767*3 {
		return false
	} else {
		r.bytes(n)
	}
	r.bytes(2)
	next := r.varint()
	return !r.bad && len(r.b) == 0 && (next == 2 || next == 3)
}

// isLoginAck: Login Acknowledged (id 0x03, no fields), without or with
// protocol compression (data length 0 = not compressed).
func isLoginAck(b []byte) bool {
	return (len(b) == 1 && b[0] == 0x03) || (len(b) == 2 && b[0] == 0x00 && b[1] == 0x03)
}

// isEncryptionResponse: id 0x01, shared secret and verify token, both
// RSA-encrypted byte arrays.
func isEncryptionResponse(b []byte) bool {
	r := mcReader{b: b}
	if r.varint() != 0x01 {
		return false
	}
	s := r.varint()
	r.bytes(s)
	tk := r.varint()
	r.bytes(tk)
	return !r.bad && len(r.b) == 0 && s >= 64 && s <= 1024 && tk >= 64 && tk <= 1024
}

// isEncryptionRequest: id 0x01, server id (at most 20 characters), public
// key, verify token, and (1.20.5+) "should authenticate".
func isEncryptionRequest(b []byte) bool {
	r := mcReader{b: b}
	if r.varint() != 0x01 {
		return false
	}
	id := r.varint()
	r.bytes(id)
	k := r.varint()
	r.bytes(k)
	tk := r.varint()
	r.bytes(tk)
	return !r.bad && id <= 80 && k >= 64 && k <= 1024 && tk >= 1 && tk <= 64 && len(r.b) <= 1
}
