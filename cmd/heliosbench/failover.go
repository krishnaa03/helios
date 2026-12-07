package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/krishnaa03/helios/client"
	pb "github.com/krishnaa03/helios/proto/heliospb"
)

const defaultNodes = "n1=helios1:9000,n2=helios2:9000,n3=helios3:9000,n4=helios4:9000,n5=helios5:9000"

type ack struct {
	key    string
	issued time.Time
	acked  time.Time
}

type writer struct {
	mu   sync.Mutex
	acks []ack
	stop chan struct{}
	done chan struct{}
}

type failoverRound struct {
	Round         int     `json:"round"`
	Killed        string  `json:"killed"`
	NewLeader     string  `json:"new_leader"`
	ElectionMs    float64 `json:"election_ms"`
	WriteOutageMs float64 `json:"write_outage_ms"`
	CatchUpMs     float64 `json:"rejoin_catch_up_ms"`
}

func runFailover(args []string) error {
	fs := flag.NewFlagSet("failover", flag.ExitOnError)
	nodes := fs.String("nodes", defaultNodes, "id=grpc-address for every node")
	prefix := fs.String("container-prefix", "helios", "container name is this prefix plus the node number")
	rounds := fs.Int("rounds", 20, "leader kills")
	out := fs.String("out", "bench/results/failover.json", "result file")
	_ = fs.Parse(args)
	addrOf := pairs(*nodes)
	var addrs []string
	for _, addr := range addrOf {
		addrs = append(addrs, addr)
	}
	cl := client.New(addrs, client.Options{Timeout: 30 * time.Second, AttemptTimeout: 100 * time.Millisecond})
	defer cl.Close()
	run := time.Now().UTC().Format("20060102T150405")
	var results []failoverRound
	var acked []ack
	for round := 1; round <= *rounds; round++ {
		r, acks, err := failoverOnce(cl, addrOf, *prefix, fmt.Sprintf("failover/%s/%03d/", run, round))
		if err != nil {
			return fmt.Errorf("round %d: %w", round, err)
		}
		r.Round = round
		fmt.Printf("round %d: killed %s, %s elected in %.0f ms, writes resumed after %.0f ms\n", round, r.Killed, r.NewLeader, r.ElectionMs, r.WriteOutageMs)
		results = append(results, r)
		acked = append(acked, acks...)
	}
	missing, err := verify(cl, "failover/"+run+"/", acked)
	if err != nil {
		return err
	}
	var election, outage []float64
	for _, r := range results {
		election, outage = append(election, r.ElectionMs), append(outage, r.WriteOutageMs)
	}
	return writeJSON(*out, map[string]any{
		"benchmark":          "failover",
		"setup":              "5-node cluster in Docker; each round SIGKILLs the current leader while one client writes sequentially, then restarts it and waits for it to catch up",
		"heartbeat_timeout":  os.Getenv("HELIOS_HEARTBEAT"),
		"rounds":             results,
		"election_ms":        summarize(election),
		"write_outage_ms":    summarize(outage),
		"acknowledged":       len(acked),
		"lost_after_restart": missing,
		"machine":            machine(),
		"recorded_at":        time.Now().UTC().Format(time.RFC3339),
	})
}

func failoverOnce(cl *client.Client, addrOf map[string]string, prefix, keyPrefix string) (failoverRound, []ack, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	all := values(addrOf)
	leader, err := findLeader(ctx, cl, all, "")
	if err != nil {
		return failoverRound{}, nil, err
	}
	w := startWriter(cl, keyPrefix)
	time.Sleep(time.Second)
	container := prefix + leader[1:]
	if err := docker("kill", "-s", "KILL", container); err != nil {
		return failoverRound{}, nil, err
	}
	killed := time.Now()
	survivors := slices.DeleteFunc(slices.Clone(all), func(a string) bool { return a == addrOf[leader] })
	next, err := findLeader(ctx, cl, survivors, leader)
	if err != nil {
		return failoverRound{}, nil, err
	}
	elected := time.Since(killed)
	time.Sleep(time.Second)
	acks := w.finish()
	outage, err := firstAckAfter(acks, killed)
	if err != nil {
		return failoverRound{}, nil, err
	}
	restarted := time.Now()
	if err := docker("start", container); err != nil {
		return failoverRound{}, nil, err
	}
	if err := waitCaughtUp(ctx, cl, addrOf[leader], addrOf[next]); err != nil {
		return failoverRound{}, nil, err
	}
	return failoverRound{Killed: leader, NewLeader: next, ElectionMs: round(ms(elected)), WriteOutageMs: round(ms(outage)), CatchUpMs: round(ms(time.Since(restarted)))}, acks, nil
}

func startWriter(cl *client.Client, prefix string) *writer {
	w := &writer{stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(w.done)
		for i := 0; ; i++ {
			select {
			case <-w.stop:
				return
			default:
			}
			key := fmt.Sprintf("%s%08d", prefix, i)
			issued := time.Now()
			if _, err := cl.Put(context.Background(), []byte(key), []byte(key)); err == nil {
				w.mu.Lock()
				w.acks = append(w.acks, ack{key: key, issued: issued, acked: time.Now()})
				w.mu.Unlock()
			}
		}
	}()
	return w
}

func (w *writer) finish() []ack {
	close(w.stop)
	<-w.done
	return w.acks
}

func firstAckAfter(acks []ack, t time.Time) (time.Duration, error) {
	for _, a := range acks {
		if a.acked.After(t) {
			return a.acked.Sub(t), nil
		}
	}
	return 0, errors.New("no write was acknowledged after the kill")
}

func waitCaughtUp(ctx context.Context, cl *client.Client, node, leader string) error {
	target, err := cl.Status(ctx, leader)
	if err != nil {
		return err
	}
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		s, err := cl.Status(attempt, node)
		cancel()
		if err == nil && s.AppliedIndex >= target.CommitIndex {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return errors.New("restarted node did not catch up")
}

func verify(cl *client.Client, prefix string, acked []ack) (int, error) {
	found := map[string]bool{}
	start := []byte(prefix)
	end := []byte(prefix[:len(prefix)-1] + "0")
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		resp, err := cl.Range(ctx, &pb.RangeRequest{Start: start, End: end, Limit: 5000})
		cancel()
		if err != nil {
			return 0, err
		}
		for _, kv := range resp.Kvs {
			found[string(kv.Key)] = true
		}
		if !resp.More || len(resp.Kvs) == 0 {
			break
		}
		start = append([]byte(string(resp.Kvs[len(resp.Kvs)-1].Key)), 0)
	}
	missing := 0
	for _, a := range acked {
		if !found[a.key] {
			missing++
		}
	}
	return missing, nil
}

func values(m map[string]string) []string {
	var out []string
	for _, v := range m {
		out = append(out, v)
	}
	slices.Sort(out)
	return out
}
