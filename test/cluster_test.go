package test

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/krishnaa03/helios/client"
	"github.com/krishnaa03/helios/internal/server"
)

type cluster struct {
	t          *testing.T
	dir        string
	peers      []server.Peer
	mu         sync.Mutex
	nodes      []*server.Node
	transports []*raft.InmemTransport
	cut        map[[2]int]bool
}

func newCluster(t *testing.T, size int) *cluster {
	t.Helper()
	c := &cluster{t: t, dir: t.TempDir(), nodes: make([]*server.Node, size), transports: make([]*raft.InmemTransport, size), cut: map[[2]int]bool{}}
	listeners := make([]net.Listener, size)
	for i := range size {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = lis
		c.peers = append(c.peers, server.Peer{ID: fmt.Sprintf("n%d", i+1), RaftAddr: fmt.Sprintf("n%d", i+1), GRPCAddr: lis.Addr().String()})
	}
	for i := range size {
		if err := c.start(i, listeners[i]); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(c.stop)
	return c
}

func (c *cluster) addrs() []string {
	var out []string
	for _, p := range c.peers {
		out = append(out, p.GRPCAddr)
	}
	return out
}

func (c *cluster) start(i int, lis net.Listener) error {
	_, tr := raft.NewInmemTransport(raft.ServerAddress(c.peers[i].RaftAddr))
	c.mu.Lock()
	c.transports[i] = tr
	c.wire()
	c.mu.Unlock()
	node, err := server.Start(server.Config{
		ID: c.peers[i].ID, Dir: filepath.Join(c.dir, c.peers[i].ID), RaftAddr: c.peers[i].RaftAddr,
		Peers: c.peers, Transport: tr, Listener: lis, HeartbeatTimeout: 100 * time.Millisecond, LogLevel: "error",
	})
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.nodes[i] = node
	c.mu.Unlock()
	return nil
}

func (c *cluster) wire() {
	for i, a := range c.transports {
		for j, b := range c.transports {
			if a == nil || b == nil || i == j {
				continue
			}
			if c.cut[[2]int{i, j}] {
				a.Disconnect(raft.ServerAddress(c.peers[j].RaftAddr))
			} else {
				a.Connect(raft.ServerAddress(c.peers[j].RaftAddr), b)
			}
		}
	}
}

func (c *cluster) kill(i int) {
	c.mu.Lock()
	node, tr := c.nodes[i], c.transports[i]
	c.nodes[i], c.transports[i] = nil, nil
	for j, other := range c.transports {
		if other != nil && j != i {
			other.Disconnect(raft.ServerAddress(c.peers[i].RaftAddr))
		}
	}
	c.mu.Unlock()
	if node != nil {
		_ = node.Close()
		_ = tr.Close()
	}
}

func (c *cluster) restart(i int) error {
	lis, err := net.Listen("tcp", c.peers[i].GRPCAddr)
	if err != nil {
		return err
	}
	return c.start(i, lis)
}

func (c *cluster) partition(minority []int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.peers {
		for j := range c.peers {
			c.cut[[2]int{i, j}] = slices.Contains(minority, i) != slices.Contains(minority, j)
		}
	}
	c.wire()
}

func (c *cluster) heal() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.cut)
	c.wire()
}

func (c *cluster) leader() int {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if i := c.currentLeader(); i >= 0 {
			return i
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader elected")
	return -1
}

func (c *cluster) currentLeader() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, n := range c.nodes {
		if n != nil && n.Raft().State() == raft.Leader {
			return i
		}
	}
	return -1
}

func (c *cluster) live() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []int
	for i, n := range c.nodes {
		if n != nil {
			out = append(out, i)
		}
	}
	return out
}

func (c *cluster) stop() {
	for i := range c.nodes {
		c.kill(i)
	}
}

func (c *cluster) client(t *testing.T, addrs ...string) *client.Client {
	if len(addrs) == 0 {
		addrs = c.addrs()
	}
	cl := client.New(addrs, client.Options{Timeout: 5 * time.Second, AttemptTimeout: 500 * time.Millisecond})
	t.Cleanup(func() { _ = cl.Close() })
	return cl
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return c
}
