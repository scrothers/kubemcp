package kube

import (
	"bytes"
	"errors"
	"io"
	"unicode/utf8"
)

// ReadTail reads r to the end, keeping its last n bytes from a line start,
// and reports whether anything was dropped. If r fails midway it returns
// the tail read so far along with the error.
func ReadTail(r io.Reader, n int) ([]byte, bool, error) {
	var (
		rerr error
		buf  []byte
		cut  bool
		part = make([]byte, 32<<10)
	)
	for {
		k, err := r.Read(part)
		buf = append(buf, part[:k]...)
		if len(buf) > 2*n {
			buf, cut = append(buf[:0:0], buf[len(buf)-n:]...), true
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			rerr = err
			break
		}
	}
	if len(buf) > n {
		buf, cut = buf[len(buf)-n:], true
	}
	if cut {
		if i := bytes.IndexByte(buf, '\n'); i >= 0 {
			buf = buf[i+1:]
		} else {
			// No line start in the chunk: don't begin mid-rune.
			for len(buf) > 0 && !utf8.RuneStart(buf[0]) {
				buf = buf[1:]
			}
		}
	}
	return buf, cut, rerr
}
