// Package chunk identifies fixed-size chunks of a byte stream by their
// SHA-256 digest.
package chunk

import "crypto/sha256"

// Len is the size of a Hash in bytes.
const Len = sha256.Size

// Hash identifies a chunk by its SHA-256 digest.
type Hash [Len]byte

// Sum returns the Hash of b.
func Sum(b []byte) Hash {
	return sha256.Sum256(b)
}
