package server

import (
	"context"
	"time"

	"github.com/hashicorp/raft"
	"github.com/krishnaa03/helios/internal/lsm"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

type collectors struct {
	requests      *prometheus.CounterVec
	latency       *prometheus.HistogramVec
	leaderChanges prometheus.Counter
}

func newCollectors(n *Node) *collectors {
	c := &collectors{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "helios_requests_total", Help: "gRPC requests by method and status code."}, []string{"method", "code"}),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "helios_request_duration_seconds",
			Help:    "gRPC request latency by method.",
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16),
		}, []string{"method"}),
		leaderChanges: prometheus.NewCounter(prometheus.CounterOpts{Name: "helios_leader_changes_total", Help: "Leadership transitions observed by this node."}),
	}
	gauge := func(name, help string, value func() float64) prometheus.Collector {
		return prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, value)
	}
	counter := func(name, help string, value func(lsm.Stats) uint64) prometheus.Collector {
		return prometheus.NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help}, func() float64 { return float64(value(n.fsm.Stats())) })
	}
	n.registry.MustRegister(
		c.requests, c.latency, c.leaderChanges,
		gauge("helios_raft_leader", "1 when this node is the Raft leader.", func() float64 { return boolFloat(n.raft.State() == raft.Leader) }),
		gauge("helios_raft_term", "Current Raft term.", func() float64 { return float64(n.raft.CurrentTerm()) }),
		gauge("helios_raft_commit_index", "Raft commit index.", func() float64 { return float64(n.raft.CommitIndex()) }),
		gauge("helios_applied_index", "Last log index applied to storage.", func() float64 { return float64(n.fsm.Applied()) }),
		gauge("helios_lsm_l0_tables", "SSTables in level 0.", func() float64 { return float64(n.fsm.Stats().L0Tables) }),
		gauge("helios_lsm_memtable_bytes", "Bytes in the active memtable.", func() float64 { return float64(n.fsm.Stats().MemtableBytes) }),
		counter("helios_lsm_commits_total", "Batches committed to the storage engine.", func(s lsm.Stats) uint64 { return s.Commits }),
		counter("helios_lsm_wal_syncs_total", "WAL fsyncs issued by the storage engine.", func(s lsm.Stats) uint64 { return s.Syncs }),
		counter("helios_lsm_flushes_total", "Memtables flushed to SSTables.", func(s lsm.Stats) uint64 { return s.Flushes }),
		counter("helios_lsm_compactions_total", "Compactions run.", func(s lsm.Stats) uint64 { return s.Compactions }),
	)
	return c
}

func (c *collectors) intercept(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := handler(ctx, req)
	c.latency.WithLabelValues(info.FullMethod).Observe(time.Since(start).Seconds())
	c.requests.WithLabelValues(info.FullMethod, status.Code(err).String()).Inc()
	return resp, err
}

func boolFloat(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
