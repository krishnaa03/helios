package test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/krishnaa03/helios/internal/history"
	pb "github.com/krishnaa03/helios/proto/heliospb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var keys = []string{"k0", "k1", "k2", "k3", "k4"}

func TestLinearizableUnderKillsAndPartitions(t *testing.T) {
	duration := 20 * time.Second
	if testing.Short() {
		duration = 6 * time.Second
	}
	c := newCluster(t, 5)
	c.leader()
	rec := history.NewRecorder()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var acked, unknown atomic.Int64
	for id := range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			work(c, t, rec, id, stop, &acked, &unknown)
		}()
	}
	events := chaos(t, c, duration)
	close(stop)
	wg.Wait()
	c.heal()
	for i := range c.peers {
		if c.nodes[i] == nil {
			if err := c.restart(i); err != nil {
				t.Fatal(err)
			}
		}
	}
	final := c.client(t)
	for _, key := range keys {
		call := rec.Now()
		resp, err := final.Get(ctx(t), []byte(key))
		if err != nil {
			t.Fatal(err)
		}
		rec.Get(99, key, call, string(resp.Kv.GetValue()))
	}
	visual := filepath.Join(t.TempDir(), "history.html")
	if result := rec.Check(2*time.Minute, visual); result != porcupine.Ok {
		t.Fatalf("history of %d operations is %v; visualization at %s", rec.Len(), result, visual)
	}
	t.Logf("linearizable: %d operations (%d acknowledged writes, %d with unknown outcome), %d chaos events", rec.Len(), acked.Load(), unknown.Load(), events)
}

func work(c *cluster, t *testing.T, rec *history.Recorder, id int, stop <-chan struct{}, acked, unknown *atomic.Int64) {
	cl := c.client(t)
	direct := directClients(t, c)
	rng := rand.New(rand.NewPCG(uint64(id), 7))
	for n := 0; ; n++ {
		select {
		case <-stop:
			return
		default:
		}
		key := keys[rng.IntN(len(keys))]
		opCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		call := rec.Now()
		if rng.IntN(2) == 0 {
			value := fmt.Sprintf("%d-%d", id, n)
			_, err := cl.Put(opCtx, []byte(key), []byte(value))
			rec.Put(id, key, value, call, err == nil)
			counter := acked
			if err != nil {
				counter = unknown
			}
			counter.Add(1)
		} else if rng.IntN(2) == 0 {
			if resp, err := cl.Get(opCtx, []byte(key)); err == nil {
				rec.Get(id, key, call, string(resp.Kv.GetValue()))
			}
		} else if resp, err := direct[rng.IntN(len(direct))].Get(opCtx, &pb.GetRequest{Key: []byte(key)}); err == nil {
			rec.Get(id, key, call, string(resp.Kv.GetValue()))
		}
		cancel()
	}
}

func directClients(t *testing.T, c *cluster) []pb.KVClient {
	var out []pb.KVClient
	for _, addr := range c.addrs() {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		out = append(out, pb.NewKVClient(conn))
	}
	return out
}

func chaos(t *testing.T, c *cluster, duration time.Duration) int {
	rng := rand.New(rand.NewPCG(42, 42))
	deadline := time.Now().Add(duration)
	events := 0
	for time.Now().Before(deadline) {
		time.Sleep(300 * time.Millisecond)
		leader := c.currentLeader()
		if leader < 0 {
			continue
		}
		events++
		switch rng.IntN(3) {
		case 0:
			c.kill(leader)
			time.Sleep(400 * time.Millisecond)
			if err := c.restart(leader); err != nil {
				t.Error(err)
				return events
			}
		case 1:
			c.partition([]int{leader, (leader + 1 + rng.IntN(4)) % 5})
			time.Sleep(700 * time.Millisecond)
			c.heal()
		case 2:
			victim := c.live()[rng.IntN(len(c.live()))]
			c.partition([]int{victim})
			time.Sleep(500 * time.Millisecond)
			c.heal()
		}
	}
	return events
}
