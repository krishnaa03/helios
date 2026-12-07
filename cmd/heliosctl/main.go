package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/krishnaa03/helios/client"
	pb "github.com/krishnaa03/helios/proto/heliospb"
)

const usage = `usage: heliosctl [-addrs host:port,...] <command>

  put <key> <value>
  get <key>
  del <key>
  range <start> <end>
  cas <key> <expected> <new>
  status`

func main() {
	addrs := flag.String("addrs", envOr("HELIOS_ADDRS", "localhost:9000"), "comma-separated gRPC addresses")
	flag.Usage = func() { fmt.Fprintln(os.Stderr, usage) }
	flag.Parse()
	list := strings.Split(*addrs, ",")
	cl := client.New(list, client.Options{})
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := run(ctx, cl, list, flag.Args()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cl *client.Client, addrs, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("%s", usage)
	}
	cmd, args := args[0], args[1:]
	switch {
	case cmd == "put" && len(args) == 2:
		resp, err := cl.Put(ctx, []byte(args[0]), []byte(args[1]))
		return show(err, "revision %d", resp.GetRevision())
	case cmd == "get" && len(args) == 1:
		resp, err := cl.Get(ctx, []byte(args[0]))
		return show(err, "%s (mod revision %d, found %v)", resp.GetKv().GetValue(), resp.GetKv().GetModRevision(), resp.GetFound())
	case cmd == "del" && len(args) == 1:
		resp, err := cl.Delete(ctx, []byte(args[0]))
		return show(err, "deleted %v at revision %d", resp.GetDeleted(), resp.GetRevision())
	case cmd == "range" && len(args) == 2:
		return printRange(ctx, cl, args[0], args[1])
	case cmd == "cas" && len(args) == 3:
		resp, err := cl.Txn(ctx, casRequest(args[0], args[1], args[2]))
		return show(err, "swapped %v at revision %d", resp.GetSucceeded(), resp.GetRevision())
	case cmd == "status":
		return printStatus(ctx, cl, addrs)
	}
	return fmt.Errorf("%s", usage)
}

func show(err error, format string, args ...any) error {
	if err != nil {
		return err
	}
	fmt.Printf(format+"\n", args...)
	return nil
}

func printRange(ctx context.Context, cl *client.Client, start, end string) error {
	resp, err := cl.Range(ctx, &pb.RangeRequest{Start: []byte(start), End: []byte(end)})
	if err != nil {
		return err
	}
	for _, kv := range resp.Kvs {
		fmt.Printf("%s = %s (mod revision %d)\n", kv.Key, kv.Value, kv.ModRevision)
	}
	return nil
}

func casRequest(key, expected, next string) *pb.TxnRequest {
	return &pb.TxnRequest{
		Compares: []*pb.Compare{{Key: []byte(key), Expect: &pb.Compare_Value{Value: []byte(expected)}}},
		Success:  []*pb.Op{{Op: &pb.Op_Put{Put: &pb.PutRequest{Key: []byte(key), Value: []byte(next)}}}},
	}
}

func printStatus(ctx context.Context, cl *client.Client, addrs []string) error {
	for _, addr := range addrs {
		s, err := cl.Status(ctx, addr)
		if err != nil {
			fmt.Printf("%-22s unreachable: %v\n", addr, err)
			continue
		}
		fmt.Printf("%-22s id=%s state=%s term=%d leader=%s applied=%d commit=%d\n", addr, s.Id, s.State, s.Term, s.LeaderId, s.AppliedIndex, s.CommitIndex)
	}
	return nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
