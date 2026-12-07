package lsm

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"
)

const (
	blockEntries    = 16
	footerSize      = 40
	tableMagic      = 0x48454c494f535354
	bloomBitsPerKey = 10
	bloomProbes     = 7
)

var errBadTable = errors.New("lsm: bad table")

type indexEntry struct {
	key    []byte
	offset uint64
}

func tablePath(dir string, id uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.sst", id))
}

type tableWriter struct {
	file     *os.File
	buf      *bufio.Writer
	offset   uint64
	count    uint64
	index    []indexEntry
	hashes   []uint64
	lastUser []byte
}

func createTable(path string) (*tableWriter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &tableWriter{file: f, buf: bufio.NewWriterSize(f, 1<<20)}, nil
}

func (w *tableWriter) add(key, value []byte) error {
	if w.count%blockEntries == 0 {
		w.index = append(w.index, indexEntry{key: bytes.Clone(key), offset: w.offset})
	}
	user, _ := splitKey(key)
	if w.count == 0 || !bytes.Equal(user, w.lastUser) {
		w.hashes = append(w.hashes, hashKey(user))
		w.lastUser = append(w.lastUser[:0], user...)
	}
	header := binary.AppendUvarint(binary.AppendUvarint(nil, uint64(len(key))), uint64(len(value)))
	for _, part := range [][]byte{header, key, value} {
		if _, err := w.buf.Write(part); err != nil {
			return err
		}
	}
	w.offset += uint64(len(header) + len(key) + len(value))
	w.count++
	return nil
}

func (w *tableWriter) finish() error {
	var index []byte
	for _, e := range w.index {
		index = binary.AppendUvarint(appendBytes(index, e.key), e.offset)
	}
	filter := newBloom(w.hashes)
	footer := make([]byte, 0, footerSize)
	for _, v := range []uint64{w.offset, w.offset + uint64(len(index)), w.count, uint64(len(filter)), tableMagic} {
		footer = binary.LittleEndian.AppendUint64(footer, v)
	}
	for _, part := range [][]byte{index, filter, footer} {
		if _, err := w.buf.Write(part); err != nil {
			return err
		}
	}
	if err := w.buf.Flush(); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	return w.file.Close()
}

func (w *tableWriter) abort() {
	_ = w.file.Close()
	_ = os.Remove(w.file.Name())
}

type table struct {
	id       uint64
	path     string
	file     *os.File
	dataEnd  uint64
	index    []indexEntry
	bloom    []byte
	count    uint64
	refs     atomic.Int32
	obsolete atomic.Bool
}

func openTable(dir string, id uint64) (*table, error) {
	path := tablePath(dir, id)
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	t := &table{id: id, path: path, file: f}
	if err := t.load(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	t.refs.Store(1)
	return t, nil
}

func (t *table) load() error {
	info, err := t.file.Stat()
	if err != nil || info.Size() < footerSize {
		return errBadTable
	}
	footer := make([]byte, footerSize)
	if _, err := t.file.ReadAt(footer, info.Size()-footerSize); err != nil {
		return err
	}
	field := func(i int) uint64 { return binary.LittleEndian.Uint64(footer[i*8:]) }
	if field(4) != tableMagic {
		return errBadTable
	}
	t.dataEnd, t.count = field(0), field(2)
	meta := make([]byte, uint64(info.Size()-footerSize)-t.dataEnd)
	if _, err := t.file.ReadAt(meta, int64(t.dataEnd)); err != nil {
		return err
	}
	split := field(1) - t.dataEnd
	t.bloom = meta[split:]
	return t.parseIndex(meta[:split])
}

func (t *table) parseIndex(block []byte) error {
	r := reader{buf: block}
	for len(r.buf) > 0 && r.err == nil {
		key := r.bytes()
		t.index = append(t.index, indexEntry{key: key, offset: r.uvarint()})
	}
	return r.err
}

func (t *table) ref() {
	t.refs.Add(1)
}

func (t *table) unref() {
	if t.refs.Add(-1) > 0 {
		return
	}
	_ = t.file.Close()
	if t.obsolete.Load() {
		_ = os.Remove(t.path)
	}
}

func (t *table) get(user []byte, version uint64) ([]byte, uint64, bool, error) {
	if !bloomMayContain(t.bloom, hashKey(user)) {
		return nil, 0, false, nil
	}
	it := t.iter(internalKey(user, version))
	if !it.valid() {
		return nil, 0, false, it.err()
	}
	found, ver := splitKey(it.key())
	if !bytes.Equal(found, user) {
		return nil, 0, false, nil
	}
	return it.value(), ver, true, nil
}

func (t *table) iter(start []byte) iterator {
	block := sort.Search(len(t.index), func(i int) bool { return compareKeys(t.index[i].key, start) > 0 }) - 1
	it := &tableIter{t: t, block: max(block, 0) - 1}
	it.next()
	for it.ok && compareKeys(it.k, start) < 0 {
		it.next()
	}
	return it
}

type tableIter struct {
	t       *table
	block   int
	buf     []byte
	k, v    []byte
	ok      bool
	failure error
}

func (it *tableIter) valid() bool   { return it.ok }
func (it *tableIter) key() []byte   { return it.k }
func (it *tableIter) value() []byte { return it.v }
func (it *tableIter) err() error    { return it.failure }

func (it *tableIter) next() {
	for len(it.buf) == 0 {
		if !it.load(it.block + 1) {
			it.ok = false
			return
		}
	}
	r := reader{buf: it.buf}
	klen, vlen := r.uvarint(), r.uvarint()
	if r.err != nil || uint64(len(r.buf)) < klen+vlen {
		it.ok, it.failure = false, errCorrupt
		return
	}
	it.k, it.v, it.buf = r.buf[:klen], r.buf[klen:klen+vlen], r.buf[klen+vlen:]
	it.ok = true
}

func (it *tableIter) load(block int) bool {
	if block >= len(it.t.index) {
		return false
	}
	end := it.t.dataEnd
	if block+1 < len(it.t.index) {
		end = it.t.index[block+1].offset
	}
	start := it.t.index[block].offset
	buf := make([]byte, end-start)
	if _, err := it.t.file.ReadAt(buf, int64(start)); err != nil {
		it.failure = err
		return false
	}
	it.block, it.buf = block, buf
	return true
}

func hashKey(user []byte) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(user)
	return h.Sum64()
}

func newBloom(hashes []uint64) []byte {
	filter := make([]byte, (max(64, len(hashes)*bloomBitsPerKey)+7)/8)
	bits := uint64(len(filter) * 8)
	for _, h := range hashes {
		delta := h>>33 | h<<31
		for i := 0; i < bloomProbes; i++ {
			filter[(h%bits)/8] |= 1 << ((h % bits) % 8)
			h += delta
		}
	}
	return filter
}

func bloomMayContain(filter []byte, h uint64) bool {
	if len(filter) == 0 {
		return true
	}
	bits := uint64(len(filter) * 8)
	delta := h>>33 | h<<31
	for i := 0; i < bloomProbes; i++ {
		if filter[(h%bits)/8]&(1<<((h%bits)%8)) == 0 {
			return false
		}
		h += delta
	}
	return true
}
