package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/krishnaa03/helios/client"
	"github.com/krishnaa03/helios/internal/history"
)

const defaultIPs = "n1=172.28.0.11,n2=172.28.0.12,n3=172.28.0.13,n4=172.28.0.14,n5=172.28.0.15"

type sample struct {
	start   int64
	latency float64
	write   bool
}

type chaosEvent struct {
	Kind   string  `json:"kind"`
	Target string  `json:"target"`
	StartS float64 `json:"start_s"`
	EndS   float64 `json:"end_s"`
}

type loadConfig struct {
	nodes, prefix, network, ips string
	clients, keys, valueSize    int
	rate, writeRatio            float64
	duration, chaosEvery, hold  time.Duration
	settle                      time.Duration
	chaos, check                bool
	out                         string
}

func runLoad(args []string) error {
	var c loadConfig
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	fs.StringVar(&c.nodes, "nodes", defaultNodes, "id=grpc-address for every node")
	fs.StringVar(&c.prefix, "container-prefix", "helios", "container name is this prefix plus the node number")
	fs.StringVar(&c.network, "network", "helios-net", "Docker network used for partitions")
	fs.StringVar(&c.ips, "ips", defaultIPs, "id=static IP for reconnecting partitioned nodes")
	fs.IntVar(&c.clients, "clients", 10000, "concurrent clients, each with its own gRPC connection")
	fs.Float64Var(&c.rate, "rate", 1, "operations per second per client")
	fs.Float64Var(&c.writeRatio, "write-ratio", 0.5, "fraction of operations that are writes")
	fs.IntVar(&c.keys, "keys", 100000, "key space size")
	fs.IntVar(&c.valueSize, "value", 100, "value size in bytes")
	fs.DurationVar(&c.duration, "duration", 2*time.Minute, "measurement time")
	fs.BoolVar(&c.chaos, "chaos", false, "kill and partition nodes during the run")
	fs.DurationVar(&c.chaosEvery, "chaos-every", 20*time.Second, "time between chaos events")
	fs.DurationVar(&c.hold, "chaos-hold", 5*time.Second, "how long a node stays killed or partitioned")
	fs.DurationVar(&c.settle, "settle", 5*time.Second, "time after a chaos event still counted as disrupted")
	fs.BoolVar(&c.check, "check", true, "check the recorded history for linearizability with Porcupine")
	fs.StringVar(&c.out, "out", "bench/results/load.json", "result file")
	profile := fs.String("cpuprofile", "", "write a CPU profile of the load generator here")
	_ = fs.Parse(args)
	if *profile != "" {
		f, err := os.Create(*profile)
		if err != nil {
			return err
		}
		defer f.Close()
		_ = pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}
	return load(c)
}

func load(c loadConfig) error {
	addrs := values(pairs(c.nodes))
	clients, connectTime, err := connectAll(addrs, c.clients)
	if err != nil {
		return err
	}
	defer closeAll(clients)
	fmt.Printf("%d clients connected in %s\n", len(clients), connectTime.Round(time.Millisecond))
	rec := history.NewRecorder()
	samples := make([][]sample, c.clients)
	var failed atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for id := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			samples[id] = drive(c, clients[id], id, rec, stop, &failed)
		}()
	}
	var events []chaosEvent
	chaosDone := make(chan struct{})
	go func() {
		defer close(chaosDone)
		if c.chaos {
			events = runChaos(c, addrs, rec)
		}
	}()
	time.Sleep(c.duration)
	close(stop)
	wg.Wait()
	<-chaosDone
	return report(c, rec, samples, events, failed.Load(), connectTime)
}

func connectAll(addrs []string, n int) ([]*client.Client, time.Duration, error) {
	start := time.Now()
	clients := make([]*client.Client, n)
	errs := make(chan error, n)
	sem := make(chan struct{}, 256)
	var wg sync.WaitGroup
	for i := range clients {
		clients[i] = client.New(addrs, client.Options{Timeout: 5 * time.Second, AttemptTimeout: time.Second})
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if _, err := clients[i].Get(ctx, []byte("warmup")); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return nil, 0, fmt.Errorf("connecting clients: %w", err)
	}
	return clients, time.Since(start), nil
}

func closeAll(clients []*client.Client) {
	for _, cl := range clients {
		_ = cl.Close()
	}
}

func drive(c loadConfig, cl *client.Client, id int, rec *history.Recorder, stop <-chan struct{}, failed *atomic.Int64) []sample {
	rng := rand.New(rand.NewPCG(uint64(id), 99))
	interval := time.Duration(float64(time.Second) / c.rate)
	time.Sleep(time.Duration(rng.Int64N(int64(interval))))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	pad := strings.Repeat(".", c.valueSize)
	var out []sample
	for n := 0; ; n++ {
		select {
		case <-stop:
			return out
		case <-ticker.C:
		}
		key := fmt.Sprintf("key%06d", rng.IntN(c.keys))
		write := rng.Float64() < c.writeRatio
		s, ok := operate(cl, rec, id, key, fmt.Sprintf("%d-%d", id, n), pad, write)
		if !ok {
			failed.Add(1)
			continue
		}
		out = append(out, s)
	}
}

func operate(cl *client.Client, rec *history.Recorder, id int, key, value, pad string, write bool) (sample, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	call := rec.Now()
	if write {
		_, err := cl.Put(ctx, []byte(key), []byte(value+pad[len(value):]))
		rec.Put(id, key, value, call, err == nil)
		return sample{start: call, latency: float64(rec.Now()-call) / 1e6, write: true}, err == nil
	}
	resp, err := cl.Get(ctx, []byte(key))
	if err != nil {
		return sample{}, false
	}
	rec.Get(id, key, call, strings.TrimRight(string(resp.Kv.GetValue()), "."))
	return sample{start: call, latency: float64(rec.Now()-call) / 1e6}, true
}

func runChaos(c loadConfig, addrs []string, rec *history.Recorder) []chaosEvent {
	status := client.New(addrs, client.Options{})
	defer status.Close()
	ips := pairs(c.ips)
	kinds := []string{"kill-leader", "partition-leader", "kill-follower"}
	var events []chaosEvent
	deadline := time.Now().Add(c.duration - c.hold - c.settle)
	for i := 0; ; i++ {
		time.Sleep(c.chaosEvery)
		if time.Now().After(deadline) {
			return events
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		leader, err := findLeader(ctx, status, addrs, "")
		cancel()
		if err != nil {
			continue
		}
		kind := kinds[i%len(kinds)]
		target := leader
		if kind == "kill-follower" {
			target = fmt.Sprintf("n%d", (int(leader[1]-'0'))%5+1)
		}
		ev := chaosEvent{Kind: kind, Target: target, StartS: float64(rec.Now()) / 1e9}
		inject(c, kind, c.prefix+target[1:], ips[target])
		ev.EndS = float64(rec.Now()) / 1e9
		fmt.Printf("chaos: %s %s at %.1fs\n", kind, target, ev.StartS)
		events = append(events, ev)
	}
}

func inject(c loadConfig, kind, container, ip string) {
	if kind == "partition-leader" {
		_ = docker("network", "disconnect", "-f", c.network, container)
		time.Sleep(c.hold)
		_ = docker("network", "connect", "--ip", ip, c.network, container)
		return
	}
	_ = docker("kill", "-s", "KILL", container)
	time.Sleep(c.hold)
	_ = docker("start", container)
}

func report(c loadConfig, rec *history.Recorder, samples [][]sample, events []chaosEvent, failed int64, connect time.Duration) error {
	var steady, disrupted, steadyWrites, steadyReads []float64
	total := 0
	for _, list := range samples {
		for _, s := range list {
			total++
			if inChaos(s.start, events, c.settle) {
				disrupted = append(disrupted, s.latency)
				continue
			}
			steady = append(steady, s.latency)
			if s.write {
				steadyWrites = append(steadyWrites, s.latency)
			} else {
				steadyReads = append(steadyReads, s.latency)
			}
		}
	}
	result := map[string]any{
		"benchmark":               "load",
		"timeline":                timeline(samples),
		"setup":                   fmt.Sprintf("5-node cluster and the load generator on one Docker VM; %d clients, each with its own gRPC connection, at %.1f ops/s each (%.0f%% writes, linearizable reads) over %d keys for %s", c.clients, c.rate, c.writeRatio*100, c.keys, c.duration),
		"clients":                 c.clients,
		"heartbeat_timeout":       os.Getenv("HELIOS_HEARTBEAT"),
		"connect_seconds":         round(connect.Seconds()),
		"successful_ops":          total,
		"failed_ops":              failed,
		"throughput_ops_per_s":    round(float64(total) / c.duration.Seconds()),
		"chaos_events":            events,
		"steady_latency_ms":       summarize(steady),
		"steady_write_latency_ms": summarize(steadyWrites),
		"steady_read_latency_ms":  summarize(steadyReads),
		"disrupted_latency_ms":    summarize(disrupted),
		"machine":                 machine(),
		"recorded_at":             time.Now().UTC().Format(time.RFC3339),
	}
	if c.check {
		start := time.Now()
		outcome := rec.Check(10*time.Minute, strings.TrimSuffix(c.out, ".json")+"-violation.html")
		result["linearizability"] = map[string]any{"checker": "porcupine", "operations": rec.Len(), "result": checkName(outcome), "check_seconds": round(time.Since(start).Seconds())}
	}
	return writeJSON(c.out, result)
}

type second struct {
	At    int     `json:"t"`
	Ops   int     `json:"ops"`
	P50Ms float64 `json:"p50_ms"`
	P99Ms float64 `json:"p99_ms"`
	MaxMs float64 `json:"max_ms"`
}

func timeline(samples [][]sample) []second {
	buckets := map[int][]float64{}
	last := 0
	for _, list := range samples {
		for _, s := range list {
			at := int(s.start / 1e9)
			buckets[at] = append(buckets[at], s.latency)
			last = max(last, at)
		}
	}
	out := make([]second, 0, last+1)
	for at := 0; at <= last; at++ {
		sum := summarize(buckets[at])
		out = append(out, second{At: at, Ops: sum.Samples, P50Ms: sum.P50, P99Ms: sum.P99, MaxMs: sum.Max})
	}
	return out
}

func inChaos(start int64, events []chaosEvent, settle time.Duration) bool {
	at := float64(start) / 1e9
	for _, ev := range events {
		if at >= ev.StartS-1 && at <= ev.EndS+settle.Seconds() {
			return true
		}
	}
	return false
}

func checkName(r porcupine.CheckResult) string {
	switch r {
	case porcupine.Ok:
		return "linearizable"
	case porcupine.Illegal:
		return "violation"
	}
	return "unknown (checker timed out)"
}
