package test

import (
	"fmt"
	"testing"
	"time"

	pb "github.com/krishnaa03/helios/proto/heliospb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestFollowerRedirectsClientsToTheLeader(t *testing.T) {
	c := newCluster(t, 5)
	leader := c.leader()
	follower := (leader + 1) % 5
	cl := c.client(t, c.peers[follower].GRPCAddr)
	if _, err := cl.Put(ctx(t), []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	got, err := cl.Get(ctx(t), []byte("k"))
	if err != nil || string(got.Kv.GetValue()) != "v" {
		t.Fatalf("get after redirect = %v, %v", got, err)
	}
}

func TestLeaderFailoverKeepsAcknowledgedWrites(t *testing.T) {
	c := newCluster(t, 5)
	cl := c.client(t)
	for i := range 200 {
		if _, err := cl.Put(ctx(t), []byte(fmt.Sprintf("k%03d", i)), []byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	old := c.leader()
	killed := time.Now()
	c.kill(old)
	if _, err := cl.Put(ctx(t), []byte("after"), []byte("failover")); err != nil {
		t.Fatal(err)
	}
	t.Logf("first write acknowledged %v after killing the leader", time.Since(killed).Round(time.Millisecond))
	resp, err := cl.Range(ctx(t), &pb.RangeRequest{Start: []byte("k"), End: []byte("l")})
	if err != nil || len(resp.Kvs) != 200 {
		t.Fatalf("after failover found %d of 200 acknowledged keys (%v)", len(resp.GetKvs()), err)
	}
}

func TestPartitionedLeaderServesNoStaleReads(t *testing.T) {
	c := newCluster(t, 5)
	cl := c.client(t)
	if _, err := cl.Put(ctx(t), []byte("k"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	old := c.leader()
	c.partition([]int{old, (old + 1) % 5})
	majority := []string{c.peers[(old+2)%5].GRPCAddr, c.peers[(old+3)%5].GRPCAddr, c.peers[(old+4)%5].GRPCAddr}
	if _, err := c.client(t, majority...).Put(ctx(t), []byte("k"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	stale := c.client(t, c.peers[old].GRPCAddr)
	resp, err := stale.Get(ctx(t), []byte("k"))
	if err == nil && string(resp.Kv.GetValue()) == "old" {
		t.Fatal("the partitioned old leader served a stale read")
	}
	if code := status.Code(err); err != nil && code != codes.Unavailable && code != codes.DeadlineExceeded {
		t.Fatalf("unexpected error from the minority side: %v", err)
	}
	c.heal()
	resp, err = cl.Get(ctx(t), []byte("k"))
	if err != nil || string(resp.Kv.GetValue()) != "new" {
		t.Fatalf("after healing got %v, %v", resp, err)
	}
}

func TestTransactionsAndRanges(t *testing.T) {
	c := newCluster(t, 3)
	cl := c.client(t)
	for _, k := range []string{"a", "b", "c", "d"} {
		if _, err := cl.Put(ctx(t), []byte(k), []byte(k+"1")); err != nil {
			t.Fatal(err)
		}
	}
	move := &pb.TxnRequest{
		Compares: []*pb.Compare{{Key: []byte("a"), Expect: &pb.Compare_Value{Value: []byte("a1")}}},
		Success: []*pb.Op{
			{Op: &pb.Op_Delete{Delete: &pb.DeleteRequest{Key: []byte("a")}}},
			{Op: &pb.Op_Put{Put: &pb.PutRequest{Key: []byte("z"), Value: []byte("a1")}}},
		},
	}
	if resp, err := cl.Txn(ctx(t), move); err != nil || !resp.Succeeded {
		t.Fatalf("txn = %v, %v", resp, err)
	}
	if resp, err := cl.Txn(ctx(t), move); err != nil || resp.Succeeded {
		t.Fatalf("second txn should fail its compare: %v, %v", resp, err)
	}
	resp, err := cl.Range(ctx(t), &pb.RangeRequest{Start: []byte("a"), End: []byte("{"), Limit: 3})
	if err != nil {
		t.Fatal(err)
	}
	var keys string
	for _, kv := range resp.Kvs {
		keys += string(kv.Key)
	}
	if keys != "bcd" || !resp.More {
		t.Fatalf("range returned %q more=%v", keys, resp.More)
	}
	dup := &pb.TxnRequest{Success: []*pb.Op{
		{Op: &pb.Op_Put{Put: &pb.PutRequest{Key: []byte("x"), Value: []byte("1")}}},
		{Op: &pb.Op_Put{Put: &pb.PutRequest{Key: []byte("x"), Value: []byte("2")}}},
	}}
	if _, err := cl.Txn(ctx(t), dup); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("duplicate writes in one branch returned %v", err)
	}
}
