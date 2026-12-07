package main

import (
	"crypto/rand"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/krishnaa03/helios/internal/lsm"
	bolt "go.etcd.io/bbolt"
)

var bucket = []byte("bench")

type store interface {
	put(key, value []byte) error
	fsyncs() uint64
	close() error
}

type lsmStore struct {
	db      *lsm.DB
	version atomic.Uint64
}

func (s *lsmStore) put(key, value []byte) error {
	var b lsm.Batch
	b.Put(key, value, s.version.Add(1))
	return s.db.Apply(&b)
}

func (s *lsmStore) fsyncs() uint64 { return s.db.Stats().Syncs }
func (s *lsmStore) close() error   { return s.db.Close() }

type boltStore struct {
	db      *bolt.DB
	batch   bool
	firstTx int
	lastTx  atomic.Int64
}

func (s *boltStore) put(key, value []byte) error {
	write := s.db.Update
	if s.batch {
		write = s.db.Batch
	}
	return write(func(tx *bolt.Tx) error {
		s.lastTx.Store(int64(tx.ID()))
		return tx.Bucket(bucket).Put(key, value)
	})
}

func (s *boltStore) fsyncs() uint64 { return uint64(s.lastTx.Load()) - uint64(s.firstTx) }
func (s *boltStore) close() error   { return s.db.Close() }

func openStore(engine, dir string) (store, error) {
	if engine == "helios-lsm" {
		db, err := lsm.Open(lsm.Options{Dir: dir, Sync: true})
		return &lsmStore{db: db}, err
	}
	db, err := bolt.Open(filepath.Join(dir, "bolt.db"), 0o644, nil)
	if err != nil {
		return nil, err
	}
	s := &boltStore{db: db, batch: engine == "bbolt-batch"}
	err = db.Update(func(tx *bolt.Tx) error {
		s.firstTx = tx.ID()
		s.lastTx.Store(int64(tx.ID()))
		_, err := tx.CreateBucketIfNotExists(bucket)
		return err
	})
	return s, err
}

type engineRun struct {
	Engine    string  `json:"engine"`
	Writers   int     `json:"writers"`
	Run       int     `json:"run"`
	Ops       int     `json:"ops"`
	Seconds   float64 `json:"seconds"`
	TPS       float64 `json:"writes_per_second"`
	Fsyncs    uint64  `json:"fsyncs"`
	LatencyMs summary `json:"latency_ms"`
}

func runEngine(args []string) error {
	fs := flag.NewFlagSet("engine", flag.ExitOnError)
	dir := fs.String("dir", os.TempDir(), "scratch directory for the stores")
	writerList := fs.String("writers", "16,64,256", "comma-separated concurrent writer counts")
	duration := fs.Duration("duration", 10*time.Second, "time per engine per run")
	valueSize := fs.Int("value", 100, "value size in bytes")
	runs := fs.Int("runs", 3, "runs per engine")
	out := fs.String("out", "bench/results/engine.json", "result file")
	_ = fs.Parse(args)
	engines := []string{"helios-lsm", "bbolt-batch", "bbolt-update"}
	var results []engineRun
	for _, writers := range ints(*writerList) {
		for run := 1; run <= *runs; run++ {
			for _, engine := range engines {
				r, err := benchEngine(engine, *dir, writers, *duration, *valueSize)
				if err != nil {
					return err
				}
				r.Writers, r.Run = writers, run
				fmt.Printf("%s writers=%d run=%d: %.0f writes/s\n", engine, writers, run, r.TPS)
				results = append(results, r)
			}
		}
	}
	return writeJSON(*out, map[string]any{
		"benchmark":       "engine",
		"workload":        "durable single-key puts (fsync before acknowledging), uniformly random 16-byte keys, empty store at the start of each run",
		"value_bytes":     *valueSize,
		"seconds_per_run": duration.Seconds(),
		"runs":            results,
		"medians":         engineMedians(results, engines, ints(*writerList)),
		"machine":         machine(),
		"recorded_at":     time.Now().UTC().Format(time.RFC3339),
	})
}

type engineMedian struct {
	Writers            int                `json:"writers"`
	WritesPerSecond    map[string]float64 `json:"writes_per_second"`
	LSMVsBboltBatch    float64            `json:"lsm_vs_bbolt_batch"`
	LSMVsBboltUpdate   float64            `json:"lsm_vs_bbolt_update"`
	LSMFsyncsPerSecond float64            `json:"lsm_fsyncs_per_second"`
}

func engineMedians(results []engineRun, engines []string, writerCounts []int) []engineMedian {
	var out []engineMedian
	for _, writers := range writerCounts {
		m := engineMedian{Writers: writers, WritesPerSecond: map[string]float64{}}
		for _, engine := range engines {
			m.WritesPerSecond[engine] = median(results, engine, writers, func(r engineRun) float64 { return r.TPS })
		}
		m.LSMVsBboltBatch = round(m.WritesPerSecond["helios-lsm"] / m.WritesPerSecond["bbolt-batch"])
		m.LSMVsBboltUpdate = round(m.WritesPerSecond["helios-lsm"] / m.WritesPerSecond["bbolt-update"])
		m.LSMFsyncsPerSecond = median(results, "helios-lsm", writers, func(r engineRun) float64 { return round(float64(r.Fsyncs) / r.Seconds) })
		out = append(out, m)
	}
	return out
}

func ints(list string) []int {
	var out []int
	for _, item := range split(list) {
		n, err := strconv.Atoi(strings.TrimSpace(item))
		if err == nil && n > 0 {
			out = append(out, n)
		}
	}
	return out
}

func benchEngine(engine, root string, writers int, duration time.Duration, valueSize int) (engineRun, error) {
	dir, err := os.MkdirTemp(root, engine+"-")
	if err != nil {
		return engineRun{}, err
	}
	defer os.RemoveAll(dir)
	s, err := openStore(engine, dir)
	if err != nil {
		return engineRun{}, err
	}
	latencies := make([][]float64, writers)
	deadline := time.Now().Add(duration)
	start := time.Now()
	var wg sync.WaitGroup
	var failure atomic.Value
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key, value := make([]byte, 16), make([]byte, valueSize)
			for time.Now().Before(deadline) {
				_, _ = rand.Read(key)
				t0 := time.Now()
				if err := s.put(append([]byte{}, key...), value); err != nil {
					failure.Store(err)
					return
				}
				latencies[w] = append(latencies[w], ms(time.Since(t0)))
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	if err, ok := failure.Load().(error); ok {
		return engineRun{}, err
	}
	var all []float64
	for _, l := range latencies {
		all = append(all, l...)
	}
	fsyncs := s.fsyncs()
	if err := s.close(); err != nil {
		return engineRun{}, err
	}
	return engineRun{Engine: engine, Ops: len(all), Seconds: round(elapsed), TPS: round(float64(len(all)) / elapsed), Fsyncs: fsyncs, LatencyMs: summarize(all)}, nil
}

func median(runs []engineRun, engine string, writers int, value func(engineRun) float64) float64 {
	var values []float64
	for _, r := range runs {
		if r.Engine == engine && r.Writers == writers {
			values = append(values, value(r))
		}
	}
	sort.Float64s(values)
	return values[len(values)/2]
}
