package lsm

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"testing"
)

type modelVersion struct {
	version uint64
	value   []byte
	deleted bool
}

type model map[string][]modelVersion

func (m model) at(key string, version uint64) ([]byte, uint64, bool) {
	var best *modelVersion
	for i, v := range m[key] {
		if v.version <= version {
			best = &m[key][i]
		}
	}
	if best == nil || best.deleted {
		return nil, 0, false
	}
	return best.value, best.version, true
}

func (m model) scan(version uint64) []string {
	var out []string
	for key := range m {
		if value, ver, ok := m.at(key, version); ok {
			out = append(out, fmt.Sprintf("%s=%s@%d", key, value, ver))
		}
	}
	slices.Sort(out)
	return out
}

func scanAll(t *testing.T, db *DB, version uint64) []string {
	t.Helper()
	var out []string
	err := db.Scan(nil, nil, version, func(key, value []byte, ver uint64) bool {
		out = append(out, fmt.Sprintf("%s=%s@%d", key, value, ver))
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func open(t *testing.T, dir string, sync bool) *DB {
	t.Helper()
	db, err := Open(Options{Dir: dir, Sync: sync, MemtableSize: 2 << 10, L0Trigger: 3})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func check(t *testing.T, db *DB, m model, rng *rand.Rand, latest uint64) {
	t.Helper()
	at := 1 + rng.Uint64N(latest)
	if got, want := scanAll(t, db, at), m.scan(at); !slices.Equal(got, want) {
		t.Fatalf("scan at %d:\n got %v\nwant %v", at, got, want)
	}
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("k%03d", rng.IntN(64))
		at := 1 + rng.Uint64N(latest)
		value, ver, ok, err := db.Get([]byte(key), at)
		wantValue, wantVer, wantOK := m.at(key, at)
		if err != nil || ok != wantOK || ver != wantVer || !bytes.Equal(value, wantValue) {
			t.Fatalf("get %s@%d = %q@%d %v %v, want %q@%d %v", key, at, value, ver, ok, err, wantValue, wantVer, wantOK)
		}
	}
}

func TestRandomizedAgainstModel(t *testing.T) {
	dir := t.TempDir()
	rng := rand.New(rand.NewPCG(1, 2))
	db := open(t, dir, false)
	m := model{}
	version := uint64(0)
	flushes, compactions := uint64(0), uint64(0)
	for step := 0; step < 6000; step++ {
		var b Batch
		for n := 1 + rng.IntN(4); n > 0; n-- {
			version++
			key := fmt.Sprintf("k%03d", rng.IntN(64))
			if rng.IntN(5) == 0 {
				b.Delete([]byte(key), version)
				m[key] = append(m[key], modelVersion{version: version, deleted: true})
				continue
			}
			value := []byte(fmt.Sprintf("v%d", version))
			b.Put([]byte(key), value, version)
			m[key] = append(m[key], modelVersion{version: version, value: value})
		}
		if err := db.Apply(&b); err != nil {
			t.Fatal(err)
		}
		if step%200 == 199 {
			check(t, db, m, rng, version)
		}
		if step%1500 == 1499 {
			flushes, compactions = flushes+db.Stats().Flushes, compactions+db.Stats().Compactions
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = open(t, dir, false)
			check(t, db, m, rng, version)
		}
	}
	flushes, compactions = flushes+db.Stats().Flushes, compactions+db.Stats().Compactions
	if flushes < 10 || compactions < 3 {
		t.Fatalf("expected many flushes and compactions, got %d and %d", flushes, compactions)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestGarbageCollectionKeepsReadsAboveWatermark(t *testing.T) {
	db := open(t, t.TempDir(), false)
	defer db.Close()
	m := model{}
	for version := uint64(1); version <= 3000; version++ {
		key := fmt.Sprintf("k%03d", version%40)
		value := []byte(fmt.Sprintf("v%d", version))
		var b Batch
		b.Put([]byte(key), value, version)
		if err := db.Apply(&b); err != nil {
			t.Fatal(err)
		}
		m[key] = append(m[key], modelVersion{version: version, value: value})
		db.SetWatermark(version / 2)
	}
	for _, at := range []uint64{2000, 2500, 3000} {
		if got, want := scanAll(t, db, at), m.scan(at); !slices.Equal(got, want) {
			t.Fatalf("scan at %d diverged after GC", at)
		}
	}
	if _, _, ok, _ := db.Get([]byte("k001"), 41); ok {
		t.Fatal("version 41 should have been collected below the watermark")
	}
}

func TestTornWALTailIsIgnored(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir, true)
	var b Batch
	b.Put([]byte("a"), []byte("1"), 1)
	if err := db.Apply(&b); err != nil {
		t.Fatal(err)
	}
	wal := walPath(dir, db.wal.id)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(wal, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{200, 0, 0, 0, 1, 2, 3, 4, 5})
	_ = f.Close()
	db = open(t, dir, true)
	defer db.Close()
	value, _, ok, err := db.Get([]byte("a"), MaxVersion)
	if err != nil || !ok || string(value) != "1" {
		t.Fatalf("got %q %v %v", value, ok, err)
	}
}

func TestConcurrentWritersShareFsyncs(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{Dir: dir, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	const writers, each = 32, 200
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				var b Batch
				b.Put([]byte(fmt.Sprintf("w%02d-%04d", w, i)), []byte("x"), uint64(w*each+i+1))
				if err := db.Apply(&b); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	stats := db.Stats()
	if stats.Commits != writers*each || stats.Syncs >= stats.Commits {
		t.Fatalf("expected grouped fsyncs, got %+v", stats)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(Options{Dir: dir, Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if n := len(scanAll(t, db, MaxVersion)); n != writers*each {
		t.Fatalf("recovered %d keys, want %d", n, writers*each)
	}
}
