package lsm

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
)

const (
	kindPut    byte = 0
	kindDelete byte = 1

	MaxVersion uint64 = math.MaxUint64
)

var errCorrupt = errors.New("lsm: corrupt record")

type entry struct {
	kind    byte
	version uint64
	key     []byte
	value   []byte
}

type Batch struct {
	entries []entry
}

func (b *Batch) Put(key, value []byte, version uint64) {
	b.entries = append(b.entries, entry{kind: kindPut, version: version, key: key, value: value})
}

func (b *Batch) Delete(key []byte, version uint64) {
	b.entries = append(b.entries, entry{kind: kindDelete, version: version, key: key})
}

func (b *Batch) Len() int {
	return len(b.entries)
}

func (b *Batch) encode(dst []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(b.entries)))
	for _, e := range b.entries {
		dst = append(dst, e.kind)
		dst = binary.AppendUvarint(dst, e.version)
		dst = appendBytes(dst, e.key)
		dst = appendBytes(dst, e.value)
	}
	return dst
}

func decodeBatch(p []byte) (*Batch, error) {
	r := reader{buf: p}
	n := r.uvarint()
	b := &Batch{entries: make([]entry, 0, min(n, 1024))}
	for i := uint64(0); i < n && r.err == nil; i++ {
		kind := r.u8()
		version := r.uvarint()
		key := r.bytes()
		value := r.bytes()
		b.entries = append(b.entries, entry{kind: kind, version: version, key: key, value: value})
	}
	return b, r.err
}

func internalKey(user []byte, version uint64) []byte {
	k := make([]byte, len(user)+8)
	copy(k, user)
	binary.BigEndian.PutUint64(k[len(user):], ^version)
	return k
}

func splitKey(ik []byte) ([]byte, uint64) {
	n := len(ik) - 8
	return ik[:n], ^binary.BigEndian.Uint64(ik[n:])
}

func compareKeys(a, b []byte) int {
	ua, _ := splitKey(a)
	ub, _ := splitKey(b)
	if c := bytes.Compare(ua, ub); c != 0 {
		return c
	}
	return bytes.Compare(a[len(a)-8:], b[len(b)-8:])
}

func appendBytes(dst, p []byte) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(p))), p...)
}

type reader struct {
	buf []byte
	err error
}

func (r *reader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.buf)
	if n <= 0 {
		r.err = errCorrupt
		return 0
	}
	r.buf = r.buf[n:]
	return v
}

func (r *reader) u8() byte {
	if r.err != nil || len(r.buf) == 0 {
		r.err = errCorrupt
		return 0
	}
	b := r.buf[0]
	r.buf = r.buf[1:]
	return b
}

func (r *reader) bytes() []byte {
	n := r.uvarint()
	if r.err != nil || uint64(len(r.buf)) < n {
		r.err = errCorrupt
		return nil
	}
	p := r.buf[:n:n]
	r.buf = r.buf[n:]
	return p
}
