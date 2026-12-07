package lsm

import (
	"bytes"
	"errors"
	"os"
	"sync"
	"sync/atomic"
)

const (
	maxGroup     = 1024
	maxImmutable = 2
)

var ErrClosed = errors.New("lsm: closed")

type Options struct {
	Dir          string
	Sync         bool
	MemtableSize int64
	L0Trigger    int
}

type Stats struct {
	Commits       uint64
	Groups        uint64
	Syncs         uint64
	Entries       uint64
	Flushes       uint64
	Compactions   uint64
	L0Tables      int
	L1Tables      int
	MemtableBytes int64
}

type commit struct {
	batch *Batch
	sync  bool
	done  chan error
}

type counters struct {
	commits, groups, syncs, entries, flushes, compactions atomic.Uint64
}

type DB struct {
	opts      Options
	mu        sync.Mutex
	cond      *sync.Cond
	mem       *memtable
	imm       []*memtable
	l0        []*table
	l1        []*table
	nextID    uint64
	wal       *walWriter
	bgErr     error
	closing   bool
	commits   chan *commit
	flushes   chan struct{}
	quit      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
	watermark atomic.Uint64
	scratch   []byte
	stats     counters
}

func Open(opts Options) (*DB, error) {
	if opts.MemtableSize <= 0 {
		opts.MemtableSize = 4 << 20
	}
	if opts.L0Trigger <= 0 {
		opts.L0Trigger = 4
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	m, err := readManifest(opts.Dir)
	if err != nil {
		return nil, err
	}
	db := &DB{opts: opts, nextID: m.NextID, commits: make(chan *commit), flushes: make(chan struct{}, 1), quit: make(chan struct{})}
	db.cond = sync.NewCond(&db.mu)
	if err := db.recover(m); err != nil {
		return nil, err
	}
	db.wg.Add(2)
	go db.commitLoop()
	go db.flushLoop()
	return db, nil
}

func (db *DB) recover(m manifest) error {
	var err error
	if db.l0, err = openTables(db.opts.Dir, m.L0); err != nil {
		return err
	}
	if db.l1, err = openTables(db.opts.Dir, m.L1); err != nil {
		return err
	}
	db.mem = newMemtable()
	for _, id := range m.WALs {
		if err := replayWAL(walPath(db.opts.Dir, id), func(b *Batch) { db.insert(db.mem, b) }); err != nil {
			return err
		}
	}
	if db.wal, err = createWAL(db.opts.Dir, db.allocID()); err != nil {
		return err
	}
	db.mem.wals = append(m.WALs, db.wal.id)
	if err := db.saveManifest(); err != nil {
		return err
	}
	return removeStray(db.opts.Dir, db.manifest())
}

func openTables(dir string, ids []uint64) ([]*table, error) {
	tables := make([]*table, 0, len(ids))
	for _, id := range ids {
		t, err := openTable(dir, id)
		if err != nil {
			return nil, err
		}
		tables = append(tables, t)
	}
	return tables, nil
}

func (db *DB) Apply(b *Batch) error {
	return db.submit(&commit{batch: b})
}

func (db *DB) Sync() error {
	return db.submit(&commit{sync: true})
}

func (db *DB) SetWatermark(version uint64) {
	db.watermark.Store(version)
}

func (db *DB) submit(c *commit) error {
	c.done = make(chan error, 1)
	select {
	case db.commits <- c:
		return <-c.done
	case <-db.quit:
		return ErrClosed
	}
}

func (db *DB) Get(key []byte, version uint64) ([]byte, uint64, bool, error) {
	v := db.acquire()
	defer v.release()
	var best []byte
	var bestVersion uint64
	consider := func(value []byte, ver uint64, ok bool) {
		if ok && (best == nil || ver > bestVersion) {
			best, bestVersion = value, ver
		}
	}
	target := internalKey(key, version)
	for _, m := range v.mems {
		consider(memGet(m, key, target))
	}
	for _, t := range v.tables {
		value, ver, ok, err := t.get(key, version)
		if err != nil {
			return nil, 0, false, err
		}
		consider(value, ver, ok)
	}
	if best == nil || best[0] == kindDelete {
		return nil, 0, false, nil
	}
	return bytes.Clone(best[1:]), bestVersion, true, nil
}

func (db *DB) Scan(start, end []byte, version uint64, fn func(key, value []byte, version uint64) bool) error {
	v := db.acquire()
	defer v.release()
	seek := internalKey(start, MaxVersion)
	iters := make([]iterator, 0, len(v.mems)+len(v.tables))
	for _, m := range v.mems {
		iters = append(iters, m.iter(seek))
	}
	for _, t := range v.tables {
		iters = append(iters, t.iter(seek))
	}
	return scanVisible(newMergeIter(iters), end, version, fn)
}

func (db *DB) Stats() Stats {
	db.mu.Lock()
	l0, l1, mem := len(db.l0), len(db.l1), db.mem.size.Load()
	db.mu.Unlock()
	return Stats{
		Commits:       db.stats.commits.Load(),
		Groups:        db.stats.groups.Load(),
		Syncs:         db.stats.syncs.Load(),
		Entries:       db.stats.entries.Load(),
		Flushes:       db.stats.flushes.Load(),
		Compactions:   db.stats.compactions.Load(),
		L0Tables:      l0,
		L1Tables:      l1,
		MemtableBytes: mem,
	}
}

func (db *DB) Close() error {
	var err error
	db.closeOnce.Do(func() {
		db.mu.Lock()
		db.closing = true
		db.cond.Broadcast()
		db.mu.Unlock()
		close(db.quit)
		db.wg.Wait()
		err = db.wal.close()
		db.mu.Lock()
		for _, t := range append(db.l0, db.l1...) {
			t.unref()
		}
		db.mu.Unlock()
	})
	return err
}

func memGet(m *memtable, user, target []byte) ([]byte, uint64, bool) {
	n := m.seek(target, nil)
	if n == nil {
		return nil, 0, false
	}
	found, ver := splitKey(n.key)
	if !bytes.Equal(found, user) {
		return nil, 0, false
	}
	return n.value, ver, true
}

func (db *DB) insert(m *memtable, b *Batch) {
	for _, e := range b.entries {
		value := make([]byte, 1+len(e.value))
		value[0] = e.kind
		copy(value[1:], e.value)
		m.put(internalKey(e.key, e.version), value)
	}
	db.stats.entries.Add(uint64(len(b.entries)))
}

func (db *DB) commitLoop() {
	defer db.wg.Done()
	for {
		select {
		case c := <-db.commits:
			group := db.gather(c)
			err := db.writeGroup(group)
			for _, c := range group {
				c.done <- err
			}
		case <-db.quit:
			return
		}
	}
}

func (db *DB) gather(first *commit) []*commit {
	group := []*commit{first}
	for len(group) < maxGroup {
		select {
		case c := <-db.commits:
			group = append(group, c)
		default:
			return group
		}
	}
	return group
}

func (db *DB) writeGroup(group []*commit) error {
	if err := db.background(); err != nil {
		return err
	}
	sync := db.opts.Sync
	for _, c := range group {
		sync = sync || c.sync
		if c.batch == nil || c.batch.Len() == 0 {
			continue
		}
		db.scratch = c.batch.encode(db.scratch[:0])
		if err := db.wal.append(db.scratch); err != nil {
			return err
		}
	}
	if err := db.wal.flush(); err != nil {
		return err
	}
	if sync {
		if err := db.wal.sync(); err != nil {
			return err
		}
		db.stats.syncs.Add(1)
	}
	db.stats.groups.Add(1)
	for _, c := range group {
		if c.batch != nil {
			db.insert(db.mem, c.batch)
			db.stats.commits.Add(1)
		}
	}
	if db.mem.size.Load() < db.opts.MemtableSize {
		return nil
	}
	return db.rotate()
}

func (db *DB) background() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.bgErr
}

func (db *DB) setBackground(err error) {
	if err == nil {
		return
	}
	db.mu.Lock()
	if db.bgErr == nil {
		db.bgErr = err
	}
	db.cond.Broadcast()
	db.mu.Unlock()
}

func (db *DB) allocID() uint64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.nextID++
	return db.nextID - 1
}

type view struct {
	mems   []*memtable
	tables []*table
}

func (db *DB) acquire() *view {
	db.mu.Lock()
	defer db.mu.Unlock()
	v := &view{mems: append([]*memtable{db.mem}, db.imm...), tables: append(append([]*table{}, db.l0...), db.l1...)}
	for _, t := range v.tables {
		t.ref()
	}
	return v
}

func (v *view) release() {
	for _, t := range v.tables {
		t.unref()
	}
}
