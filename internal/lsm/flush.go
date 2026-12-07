package lsm

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const manifestName = "MANIFEST"

type manifest struct {
	NextID uint64   `json:"next_id"`
	L0     []uint64 `json:"l0"`
	L1     []uint64 `json:"l1"`
	WALs   []uint64 `json:"wals"`
}

func (db *DB) rotate() error {
	wal, err := createWAL(db.opts.Dir, db.allocID())
	if err != nil {
		return err
	}
	if err := db.wal.close(); err != nil {
		return err
	}
	db.mu.Lock()
	for len(db.imm) >= maxImmutable && !db.closing && db.bgErr == nil {
		db.cond.Wait()
	}
	db.imm = append([]*memtable{db.mem}, db.imm...)
	db.mem = newMemtable()
	db.mem.wals = []uint64{wal.id}
	db.wal = wal
	err = db.saveManifest()
	db.mu.Unlock()
	select {
	case db.flushes <- struct{}{}:
	default:
	}
	return err
}

func (db *DB) flushLoop() {
	defer db.wg.Done()
	for {
		select {
		case <-db.flushes:
			db.setBackground(db.flushAll())
		case <-db.quit:
			return
		}
	}
}

func (db *DB) flushAll() error {
	for mem := db.oldestImmutable(); mem != nil; mem = db.oldestImmutable() {
		if err := db.flush(mem); err != nil {
			return err
		}
		if err := db.maybeCompact(); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) oldestImmutable() *memtable {
	db.mu.Lock()
	defer db.mu.Unlock()
	if len(db.imm) == 0 {
		return nil
	}
	return db.imm[len(db.imm)-1]
}

func (db *DB) flush(mem *memtable) error {
	t, err := db.writeTable(&memIter{n: mem.head.next[0].Load()}, false)
	if err != nil {
		return err
	}
	db.mu.Lock()
	if t != nil {
		db.l0 = append([]*table{t}, db.l0...)
	}
	db.imm = db.imm[:len(db.imm)-1]
	err = db.saveManifest()
	db.cond.Broadcast()
	db.mu.Unlock()
	for _, id := range mem.wals {
		_ = os.Remove(walPath(db.opts.Dir, id))
	}
	db.stats.flushes.Add(1)
	return err
}

func (db *DB) maybeCompact() error {
	db.mu.Lock()
	if len(db.l0) < db.opts.L0Trigger {
		db.mu.Unlock()
		return nil
	}
	inputs := append(append([]*table{}, db.l0...), db.l1...)
	for _, t := range inputs {
		t.ref()
	}
	db.mu.Unlock()
	defer func() {
		for _, t := range inputs {
			t.unref()
		}
	}()
	return db.compact(inputs)
}

func (db *DB) compact(inputs []*table) error {
	iters := make([]iterator, len(inputs))
	for i, t := range inputs {
		it := &tableIter{t: t, block: -1}
		it.next()
		iters[i] = it
	}
	out, err := db.writeTable(newMergeIter(iters), true)
	if err != nil {
		return err
	}
	db.mu.Lock()
	db.l0 = slices.DeleteFunc(db.l0, func(t *table) bool { return slices.Contains(inputs, t) })
	db.l1 = nil
	if out != nil {
		db.l1 = []*table{out}
	}
	err = db.saveManifest()
	db.mu.Unlock()
	for _, t := range inputs {
		t.obsolete.Store(true)
		t.unref()
	}
	db.stats.compactions.Add(1)
	return err
}

func (db *DB) writeTable(it iterator, collect bool) (*table, error) {
	id := db.allocID()
	w, err := createTable(tablePath(db.opts.Dir, id))
	if err != nil {
		return nil, err
	}
	gc := collector{watermark: db.watermark.Load()}
	written := 0
	for ; it.valid(); it.next() {
		if collect && !gc.keep(it.key(), it.value()) {
			continue
		}
		if err := w.add(it.key(), it.value()); err != nil {
			w.abort()
			return nil, err
		}
		written++
	}
	if err := it.err(); err != nil || written == 0 {
		w.abort()
		return nil, err
	}
	if err := w.finish(); err != nil {
		w.abort()
		return nil, err
	}
	return openTable(db.opts.Dir, id)
}

type collector struct {
	watermark uint64
	user      []byte
	started   bool
	decided   bool
}

func (c *collector) keep(key, value []byte) bool {
	user, version := splitKey(key)
	if !c.started || !bytes.Equal(user, c.user) {
		c.user, c.started, c.decided = append(c.user[:0], user...), true, false
	}
	if version > c.watermark {
		return true
	}
	if c.decided {
		return false
	}
	c.decided = true
	return value[0] != kindDelete
}

func (db *DB) manifest() manifest {
	m := manifest{NextID: db.nextID}
	for _, t := range db.l0 {
		m.L0 = append(m.L0, t.id)
	}
	for _, t := range db.l1 {
		m.L1 = append(m.L1, t.id)
	}
	for i := len(db.imm) - 1; i >= 0; i-- {
		m.WALs = append(m.WALs, db.imm[i].wals...)
	}
	m.WALs = append(m.WALs, db.mem.wals...)
	return m
}

func (db *DB) saveManifest() error {
	data, err := json.Marshal(db.manifest())
	if err != nil {
		return err
	}
	tmp := filepath.Join(db.opts.Dir, manifestName+".tmp")
	if err := writeSynced(tmp, data); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(db.opts.Dir, manifestName)); err != nil {
		return err
	}
	return syncDir(db.opts.Dir)
}

func readManifest(dir string) (manifest, error) {
	data, err := os.ReadFile(filepath.Join(dir, manifestName))
	if errors.Is(err, fs.ErrNotExist) {
		return manifest{NextID: 1}, nil
	}
	if err != nil {
		return manifest{}, err
	}
	var m manifest
	return m, json.Unmarshal(data, &m)
}

func writeSynced(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func removeStray(dir string, m manifest) error {
	live := map[string]bool{}
	for _, id := range append(append(slices.Clone(m.L0), m.L1...), m.WALs...) {
		live[filepath.Base(tablePath(dir, id))] = true
		live[filepath.Base(walPath(dir, id))] = true
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		name := e.Name()
		stray := (strings.HasSuffix(name, ".sst") || strings.HasSuffix(name, ".wal")) && !live[name]
		if stray {
			_ = os.Remove(filepath.Join(dir, name))
		}
	}
	return nil
}
