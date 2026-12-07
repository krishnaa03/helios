package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/krishnaa03/helios/client"
)

const usage = `usage: heliosbench <engine|failover|load> [flags]`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	modes := map[string]func([]string) error{"engine": runEngine, "failover": runFailover, "load": runLoad}
	run, ok := modes[os.Args[1]]
	if !ok {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	if err := run(os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type summary struct {
	Samples int     `json:"samples"`
	Mean    float64 `json:"mean"`
	P50     float64 `json:"p50"`
	P95     float64 `json:"p95"`
	P99     float64 `json:"p99"`
	P999    float64 `json:"p999"`
	Max     float64 `json:"max"`
}

func summarize(values []float64) summary {
	if len(values) == 0 {
		return summary{}
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	at := func(q float64) float64 { return round(sorted[min(len(sorted)-1, int(q*float64(len(sorted))))]) }
	total := 0.0
	for _, v := range sorted {
		total += v
	}
	return summary{Samples: len(sorted), Mean: round(total / float64(len(sorted))), P50: at(0.5), P95: at(0.95), P99: at(0.99), P999: at(0.999), Max: round(sorted[len(sorted)-1])}
}

func round(v float64) float64 {
	return math.Round(v*1000) / 1000
}

func ms(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

func writeJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	fmt.Printf("wrote %s\n", path)
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

type machineInfo struct {
	OS        string `json:"os"`
	Arch      string `json:"arch"`
	CPUs      int    `json:"cpus"`
	MemoryGB  string `json:"memory_gb,omitempty"`
	Kernel    string `json:"kernel,omitempty"`
	GoVersion string `json:"go"`
}

func machine() machineInfo {
	info := machineInfo{OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), GoVersion: runtime.Version()}
	if out, err := exec.Command("uname", "-r").Output(); err == nil {
		info.Kernel = strings.TrimSpace(string(out))
	}
	if data, err := os.ReadFile("/proc/meminfo"); err == nil {
		var kb float64
		_, _ = fmt.Sscanf(string(data), "MemTotal: %f kB", &kb)
		info.MemoryGB = fmt.Sprintf("%.1f", kb/(1<<20))
	}
	return info
}

func split(list string) []string {
	return strings.Split(list, ",")
}

func pairs(list string) map[string]string {
	out := map[string]string{}
	for _, item := range split(list) {
		if k, v, ok := strings.Cut(item, "="); ok {
			out[k] = v
		}
	}
	return out
}

func docker(args ...string) error {
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker %s: %v: %s", strings.Join(args, " "), err, out)
	}
	return nil
}

func findLeader(ctx context.Context, cl *client.Client, addrs []string, not string) (string, error) {
	for ctx.Err() == nil {
		for _, addr := range addrs {
			attempt, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			s, err := cl.Status(attempt, addr)
			cancel()
			if err == nil && s.State == "Leader" && s.Id != not {
				return s.Id, nil
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	return "", errors.New("no leader found")
}
