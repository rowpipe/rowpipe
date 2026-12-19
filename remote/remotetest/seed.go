package remotetest

import (
	"bytes"
	"errors"
	"hash/fnv"
	"io"
)

// Seed is one object the suite asks a backend to create.
type Seed struct {
	// Key is the key the object must be listable and openable under.
	Key string
	// Size is the content length in bytes.
	Size int64
	// Content returns a fresh reader over exactly Size bytes, positioned at the
	// start. It is seekable so a backend can use an upload that needs a known
	// length and a rewindable body (an unchunked signed S3 PUT). Call it once per
	// upload attempt; large seeds are generated on the fly and never held in memory.
	Content func() io.ReadSeeker
}

// Bytes is a seed with literal content.
func Bytes(key string, data []byte) Seed {
	return Seed{
		Key:     key,
		Size:    int64(len(data)),
		Content: func() io.ReadSeeker { return bytes.NewReader(data) },
	}
}

// Generated is a seed of size bytes of deterministic pseudo-random content derived
// from the key, produced on demand so a multi-hundred-megabyte seed costs no memory.
func Generated(key string, size int64) Seed {
	h := fnv.New64a()
	h.Write([]byte(key))
	seed := h.Sum64()
	return Seed{
		Key:     key,
		Size:    size,
		Content: func() io.ReadSeeker { return &genReader{size: size, seed: seed} },
	}
}

// genReader is an io.ReadSeeker over a byte sequence that is a pure function of
// (seed, offset).
type genReader struct {
	size, off int64
	seed      uint64
}

func (g *genReader) Read(p []byte) (int, error) {
	if g.off >= g.size {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), g.size-g.off))
	var block uint64
	blockIdx := int64(-1)
	for i := range n {
		pos := g.off + int64(i)
		if idx := pos / 8; idx != blockIdx {
			block = splitmix64(g.seed + uint64(idx))
			blockIdx = idx
		}
		p[i] = byte(block >> (8 * uint(pos%8)))
	}
	g.off += int64(n)
	return n, nil
}

func (g *genReader) Seek(offset int64, whence int) (int64, error) {
	var abs int64
	switch whence {
	case io.SeekStart:
		abs = offset
	case io.SeekCurrent:
		abs = g.off + offset
	case io.SeekEnd:
		abs = g.size + offset
	default:
		return 0, errors.New("remotetest: bad whence")
	}
	if abs < 0 {
		return 0, errors.New("remotetest: negative seek position")
	}
	g.off = abs
	return abs, nil
}

func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}
