package fcn

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"

	"fcn/internal/cache"
	"fcn/internal/chunk"
)

func encode(t *testing.T, f frame) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := bufio.NewWriter(&buf)
	if err := writeFrame(w, f); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestFrameRoundTripAllTypes(t *testing.T) {
	h := chunk.Sum([]byte("x"))
	cases := []frame{
		{typ: typeData, seq: 0, hash: h, payload: []byte("hello")},
		{typ: typeRef, seq: 1 << 40, hash: h},
		{typ: typeRaw, seq: 7, payload: []byte("hi")},
		{typ: typeRaw, seq: 8},
		{typ: typeFin, seq: 99},
		{typ: typeNack, seq: 3},
		{typ: typeAck, seq: 12},
	}
	for _, want := range cases {
		b := encode(t, want)
		got, err := readFrame(bufio.NewReader(bytes.NewReader(b)))
		if err != nil {
			t.Fatalf("type %d: %v", want.typ, err)
		}
		if got.typ != want.typ || got.seq != want.seq || got.hash != want.hash || !bytes.Equal(got.payload, want.payload) {
			t.Fatalf("type %d: round trip mismatch: %+v vs %+v", want.typ, got, want)
		}
	}
}

// The point of version 2: a small RAW frame is a few bytes, not 45.
func TestRawHeaderIsCompact(t *testing.T) {
	payload := make([]byte, 100)
	b := encode(t, frame{typ: typeRaw, seq: 300, payload: payload})
	header := len(b) - len(payload)
	if header > 4 {
		t.Fatalf("RAW header = %d bytes, want <= 4", header)
	}
	dataHeader := len(encode(t, frame{typ: typeData, seq: 300, payload: payload})) - len(payload)
	if dataHeader > 1+2+chunk.Len+3 {
		t.Fatalf("DATA header = %d bytes, want <= %d", dataHeader, 1+2+chunk.Len+3)
	}
}

func TestMalformedFramesRejected(t *testing.T) {
	cases := map[string][]byte{
		"unknown type":      {0x7f, 0x00, 0x00},
		"control with body": {byte(typeAck), 0x01, 0x02, 'x', 'y'},
		"oversized length":  append([]byte{byte(typeRaw), 0x00}, encodeUvarint(MaxPayload+1)...),
	}
	for name, b := range cases {
		_, err := readFrame(bufio.NewReader(bytes.NewReader(b)))
		if !errors.Is(err, errBadFrame) {
			t.Errorf("%s: err = %v, want malformed", name, err)
		}
	}
}

func TestTruncatedFrameIsMalformedNotEOF(t *testing.T) {
	b := encode(t, frame{typ: typeRaw, seq: 1, payload: []byte("abcdef")})
	_, err := readFrame(bufio.NewReader(bytes.NewReader(b[:len(b)-2])))
	if !errors.Is(err, errBadFrame) {
		t.Fatalf("truncated payload: err = %v, want malformed", err)
	}
	// A clean end of stream at a frame boundary is io.EOF.
	_, err = readFrame(bufio.NewReader(bytes.NewReader(nil)))
	if !errors.Is(err, io.EOF) {
		t.Fatalf("empty stream: err = %v, want io.EOF", err)
	}
}

// Frames that are not yet deliverable (a gap before them) must not grow the
// receiver without limit.
func TestReceiverPendingLimitFailsSession(t *testing.T) {
	ob := newOutbox(outboxDepth, outboxBytes)
	r := newReceiver(cache.New(1<<20), ob, io.Discard)
	big := make([]byte, MaxPayload)
	var err error
	// Seq 0 never arrives, so nothing is delivered and everything pends.
	for seq := uint64(1); seq <= 32 && err == nil; seq++ {
		err = r.handle(frame{typ: typeRaw, seq: seq, payload: big})
	}
	if !errors.Is(err, errPendingLimit) {
		t.Fatalf("err = %v, want pending limit", err)
	}
}

func encodeUvarint(v uint64) []byte {
	var b []byte
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}
