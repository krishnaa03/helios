package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/krishnaa03/helios/internal/server"
)

func main() {
	var cfg server.Config
	var peers string
	flag.StringVar(&cfg.ID, "id", "", "this node's ID, which must appear in -peers")
	flag.StringVar(&cfg.Dir, "dir", "data", "data directory")
	flag.StringVar(&cfg.RaftAddr, "raft", "", "advertised Raft address, host:port")
	flag.StringVar(&cfg.GRPCAddr, "grpc", ":9000", "gRPC listen address")
	flag.StringVar(&cfg.MetricsAddr, "metrics", ":9100", "Prometheus metrics listen address, empty to disable")
	flag.StringVar(&peers, "peers", "", "cluster members as id=raft-host:port=grpc-host:port, comma separated")
	flag.DurationVar(&cfg.HeartbeatTimeout, "heartbeat", 200*time.Millisecond, "Raft heartbeat, election and leader-lease timeout")
	flag.StringVar(&cfg.LogLevel, "log-level", "warn", "Raft log level")
	flag.Parse()

	if os.Getenv("HELIOS_PROFILE") != "" {
		runtime.SetMutexProfileFraction(10)
		runtime.SetBlockProfileRate(int(time.Millisecond))
	}
	var err error
	if cfg.Peers, err = parsePeers(peers); err != nil || cfg.ID == "" || cfg.RaftAddr == "" {
		fmt.Fprintln(os.Stderr, "usage: helios -id n1 -raft host:7000 -peers n1=host1:7000=host1:9000,...")
		os.Exit(2)
	}
	node, err := server.Start(cfg)
	if err != nil {
		log.Fatalf("start: %v", err)
	}
	log.Printf("helios %s serving gRPC on %s, Raft on %s", cfg.ID, cfg.GRPCAddr, cfg.RaftAddr)
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	if err := node.Close(); err != nil {
		log.Printf("shutdown: %v", err)
	}
}

func parsePeers(spec string) ([]server.Peer, error) {
	var peers []server.Peer
	for _, item := range strings.Split(spec, ",") {
		parts := strings.Split(strings.TrimSpace(item), "=")
		if len(parts) != 3 {
			return nil, fmt.Errorf("bad peer %q", item)
		}
		peers = append(peers, server.Peer{ID: parts[0], RaftAddr: parts[1], GRPCAddr: parts[2]})
	}
	return peers, nil
}
