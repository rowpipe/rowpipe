package remote

// This file holds what every Writer needs before it may commit an upload.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
)

// ValidateObjectKey reports why key cannot name an object to Put or Delete: it
// fails ValidateKey or ends in "/". These are the keys a Reader can list.
func ValidateObjectKey(key string) error {
	if err := ValidateKey(key); err != nil {
		return err
	}
	if strings.HasSuffix(key, "/") {
		return fmt.Errorf("remote: %q ends in \"/\", which names a folder, not an object", key)
	}
	return nil
}

var errBodyTooLong = errors.New("remote: body is longer than the size given to Put")

// PutBody is the body a Writer uploads: exactly size bytes of the caller's reader.
// Read fails with an error when the reader ends early (io.ErrUnexpectedEOF), holds
// more than size bytes, fails, or the context is cancelled. It fails before the
// last byte has been handed out, so a store that commits once it has received size
// bytes never commits a wrong object.
type PutBody struct {
	ctx  context.Context
	r    io.Reader
	left int64
	// done and err are read by Err, possibly while an HTTP transport is still
	// reading the body on another goroutine.
	done atomic.Bool
	err  atomic.Pointer[error]
}

// NewPutBody wraps body for an upload of size bytes. size must not be negative.
func NewPutBody(ctx context.Context, body io.Reader, size int64) *PutBody {
	return &PutBody{ctx: ctx, r: body, left: size}
}

// Read implements io.Reader.
func (b *PutBody) Read(p []byte) (int, error) {
	if failed := b.err.Load(); failed != nil {
		return 0, *failed
	}
	if b.done.Load() {
		return 0, io.EOF
	}
	if err := b.ctx.Err(); err != nil {
		return 0, b.fail(err)
	}
	if b.left == 0 { // an empty object: nothing to hand out, but the source must be empty too
		if err := requireEOF(b.r); err != nil {
			return 0, b.fail(err)
		}
		b.done.Store(true)
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	n, err := b.r.Read(p[:min(int64(len(p)), b.left)])
	if int64(n) == b.left {
		// The final chunk: withhold it unless the source ends exactly here.
		if err == nil {
			err = requireEOF(b.r)
		} else if errors.Is(err, io.EOF) {
			err = nil
		}
		if err != nil {
			return 0, b.fail(err)
		}
		b.left = 0
		b.done.Store(true)
		return n, nil
	}
	b.left -= int64(n)
	if err != nil {
		// An end of stream here is a truncation. It must not look like io.EOF to the
		// uploader, even wrapped.
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return n, b.fail(err)
	}
	return n, nil
}

// Err reports why the upload must not be committed: the failure Read hit, or
// io.ErrUnexpectedEOF when fewer than size bytes have been read so far. It is nil
// once all size bytes were handed out and the source was seen to end.
func (b *PutBody) Err() error {
	if failed := b.err.Load(); failed != nil {
		return *failed
	}
	if !b.done.Load() {
		return io.ErrUnexpectedEOF
	}
	return nil
}

// Failure is the error Read returned, or nil. A Writer whose upload failed reports
// it in place of the transport error it caused.
func (b *PutBody) Failure() error {
	if failed := b.err.Load(); failed != nil {
		return *failed
	}
	return nil
}

func (b *PutBody) fail(err error) error {
	b.err.Store(&err)
	return err
}

// requireEOF reads past the expected end of a body.
func requireEOF(r io.Reader) error {
	var one [1]byte
	for range 100 {
		n, err := r.Read(one[:])
		switch {
		case n > 0:
			return errBodyTooLong
		case errors.Is(err, io.EOF):
			return nil
		case err != nil:
			return err
		}
	}
	return io.ErrNoProgress
}
