package server

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftwal "github.com/hashicorp/raft-wal"
	"github.com/krishnaa03/helios/internal/fsm"
	pb "github.com/krishnaa03/helios/proto/heliospb"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
)

type Peer struct {
	ID       string
	RaftAddr string
	GRPCAddr string
}

type Config struct {
	ID               string
	Dir              string
	RaftAddr         string
	GRPCAddr         string
	MetricsAddr      string
	Peers            []Peer
	Transport        raft.Transport
	Listener         net.Listener
	HeartbeatTimeout time.Duration
	LogLevel         string
}

type Node struct {
	pb.UnimplementedKVServer
	cfg       Config
	raft      *raft.Raft
	fsm       *fsm.FSM
	store     *raftwal.WAL
	transport raft.Transport
	grpc      *grpc.Server
	metrics   *http.Server
	registry  *prometheus.Registry
	peers     map[raft.ServerID]Peer
	readyTerm atomic.Uint64
	stats     *collectors
}

func Start(cfg Config) (*Node, error) {
	n := &Node{cfg: cfg, peers: map[raft.ServerID]Peer{}, registry: prometheus.NewRegistry()}
	for _, p := range cfg.Peers {
		n.peers[raft.ServerID(p.ID)] = p
	}
	if err := n.open(); err != nil {
		n.Close()
		return nil, err
	}
	return n, nil
}

func (n *Node) open() error {
	if err := os.MkdirAll(n.cfg.Dir, 0o755); err != nil {
		return err
	}
	var err error
	if n.fsm, err = fsm.Open(fsm.Options{Dir: filepath.Join(n.cfg.Dir, "data")}); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(n.cfg.Dir, "raft"), 0o755); err != nil {
		return err
	}
	if n.store, err = raftwal.Open(filepath.Join(n.cfg.Dir, "raft")); err != nil {
		return err
	}
	if n.transport, err = n.openTransport(); err != nil {
		return err
	}
	if err := n.startRaft(); err != nil {
		return err
	}
	n.stats = newCollectors(n)
	go n.watchLeadership()
	if err := n.serveMetrics(); err != nil {
		return err
	}
	return n.serveGRPC()
}

func (n *Node) openTransport() (raft.Transport, error) {
	if n.cfg.Transport != nil {
		return n.cfg.Transport, nil
	}
	advertise, err := net.ResolveTCPAddr("tcp", n.cfg.RaftAddr)
	if err != nil {
		return nil, err
	}
	bind := fmt.Sprintf(":%d", advertise.Port)
	return raft.NewTCPTransport(bind, advertise, 16, 2*time.Second, io.Discard)
}

func (n *Node) startRaft() error {
	conf := raft.DefaultConfig()
	conf.LocalID = raft.ServerID(n.cfg.ID)
	heartbeat := n.cfg.HeartbeatTimeout
	if heartbeat == 0 {
		heartbeat = 150 * time.Millisecond
	}
	conf.HeartbeatTimeout = heartbeat
	conf.ElectionTimeout = heartbeat
	conf.LeaderLeaseTimeout = heartbeat
	conf.CommitTimeout = 5 * time.Millisecond
	conf.MaxAppendEntries = 512
	conf.BatchApplyCh = true
	conf.NoSnapshotRestoreOnStart = true
	conf.Logger = hclog.New(&hclog.LoggerOptions{Name: "raft/" + n.cfg.ID, Level: hclog.LevelFromString(n.cfg.LogLevel), Output: os.Stderr})
	snapshots, err := raft.NewFileSnapshotStore(filepath.Join(n.cfg.Dir, "snapshots"), 2, io.Discard)
	if err != nil {
		return err
	}
	existing, err := raft.HasExistingState(n.store, n.store, snapshots)
	if err != nil {
		return err
	}
	if n.raft, err = raft.NewRaft(conf, n.fsm, n.store, n.store, snapshots, n.transport); err != nil {
		return err
	}
	if existing {
		return nil
	}
	if err := n.raft.BootstrapCluster(n.configuration()).Error(); err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
		return err
	}
	return nil
}

func (n *Node) configuration() raft.Configuration {
	var c raft.Configuration
	for _, p := range n.cfg.Peers {
		c.Servers = append(c.Servers, raft.Server{ID: raft.ServerID(p.ID), Address: raft.ServerAddress(p.RaftAddr), Suffrage: raft.Voter})
	}
	return c
}

func (n *Node) watchLeadership() {
	for leader := range n.raft.LeaderCh() {
		n.readyTerm.Store(0)
		n.stats.leaderChanges.Inc()
		if leader && n.raft.Barrier(10*time.Second).Error() == nil {
			n.readyTerm.Store(n.raft.CurrentTerm())
		}
	}
}

func (n *Node) serveGRPC() error {
	lis := n.cfg.Listener
	if lis == nil {
		var err error
		if lis, err = net.Listen("tcp", n.cfg.GRPCAddr); err != nil {
			return err
		}
	}
	n.grpc = grpc.NewServer(
		grpc.UnaryInterceptor(n.stats.intercept),
		grpc.MaxConcurrentStreams(1024),
		grpc.SharedWriteBuffer(true),
		grpc.ReadBufferSize(4<<10),
		grpc.InitialWindowSize(1<<20),
		grpc.InitialConnWindowSize(1<<20),
		grpc.NumStreamWorkers(uint32(runtime.NumCPU())),
	)
	pb.RegisterKVServer(n.grpc, n)
	go func() { _ = n.grpc.Serve(lis) }()
	return nil
}

func (n *Node) serveMetrics() error {
	if n.cfg.MetricsAddr == "" {
		return nil
	}
	lis, err := net.Listen("tcp", n.cfg.MetricsAddr)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(n.registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok\n") })
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	n.metrics = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = n.metrics.Serve(lis) }()
	return nil
}

func (n *Node) Close() error {
	if n.grpc != nil {
		n.grpc.Stop()
	}
	if n.metrics != nil {
		_ = n.metrics.Close()
	}
	var errs []error
	if n.raft != nil {
		errs = append(errs, n.raft.Shutdown().Error())
	}
	if closer, ok := n.transport.(io.Closer); ok && n.cfg.Transport == nil {
		errs = append(errs, closer.Close())
	}
	if n.store != nil {
		errs = append(errs, n.store.Close())
	}
	if n.fsm != nil {
		errs = append(errs, n.fsm.Close())
	}
	return errors.Join(errs...)
}

func (n *Node) Raft() *raft.Raft {
	return n.raft
}

func (n *Node) leaderAddr() (string, string) {
	_, id := n.raft.LeaderWithID()
	return string(id), n.peers[id].GRPCAddr
}
