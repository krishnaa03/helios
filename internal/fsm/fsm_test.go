package fsm

import (
	"bytes"
	"testing"

	"github.com/hashicorp/raft"
	pb "github.com/krishnaa03/helios/proto/heliospb"
	"google.golang.org/protobuf/proto"
)

type harness struct {
	t     *testing.T
	fsm   *FSM
	index uint64
}

func newHarness(t *testing.T, dir string) *harness {
	t.Helper()
	f, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return &harness{t: t, fsm: f, index: f.Applied()}
}

func (h *harness) apply(cmd *pb.Command) any {
	h.t.Helper()
	data, err := proto.Marshal(cmd)
	if err != nil {
		h.t.Fatal(err)
	}
	h.index++
	return h.fsm.Apply(&raft.Log{Index: h.index, Type: raft.LogCommand, Data: data})
}

func put(client, seq uint64, key, value string) *pb.Command {
	return &pb.Command{Op: &pb.Command_Put{Put: &pb.PutRequest{Session: &pb.Session{ClientId: client, Seq: seq}, Key: []byte(key), Value: []byte(value)}}}
}

func (h *harness) value(key string, revision uint64) string {
	h.t.Helper()
	resp, err := h.fsm.Get([]byte(key), revision)
	if err != nil {
		h.t.Fatal(err)
	}
	if !resp.Found {
		return "<absent>"
	}
	return string(resp.Kv.Value)
}

func TestDuplicateRequestsApplyOnce(t *testing.T) {
	h := newHarness(t, t.TempDir())
	first := h.apply(put(7, 1, "k", "a")).(*pb.CommandResult)
	h.apply(put(8, 1, "k", "b"))
	retry := h.apply(put(7, 1, "k", "a")).(*pb.CommandResult)
	if !proto.Equal(first, retry) {
		t.Fatalf("retry returned %v, want cached %v", retry, first)
	}
	if got := h.value("k", 0); got != "b" {
		t.Fatalf("retry re-applied the write: k=%s", got)
	}
	if err := h.apply(put(7, 0, "k", "z")); err != ErrStaleRequest {
		t.Fatalf("older sequence returned %v, want ErrStaleRequest", err)
	}
}

func TestTxnComparesAndBranches(t *testing.T) {
	h := newHarness(t, t.TempDir())
	h.apply(put(0, 0, "balance", "10"))
	casTo := func(expect, next string) *pb.TxnResponse {
		cmd := &pb.Command{Op: &pb.Command_Txn{Txn: &pb.TxnRequest{
			Compares: []*pb.Compare{{Key: []byte("balance"), Expect: &pb.Compare_Value{Value: []byte(expect)}}},
			Success:  []*pb.Op{{Op: &pb.Op_Put{Put: &pb.PutRequest{Key: []byte("balance"), Value: []byte(next)}}}},
			Failure:  []*pb.Op{{Op: &pb.Op_Get{Get: &pb.GetRequest{Key: []byte("balance")}}}},
		}}}
		return h.apply(cmd).(*pb.CommandResult).GetTxn()
	}
	if resp := casTo("10", "7"); !resp.Succeeded {
		t.Fatal("matching compare should succeed")
	}
	resp := casTo("10", "1")
	if resp.Succeeded || string(resp.Results[0].GetGet().Kv.Value) != "7" {
		t.Fatalf("stale compare should fail and return the current value, got %v", resp)
	}
	absent := &pb.Command{Op: &pb.Command_Txn{Txn: &pb.TxnRequest{
		Compares: []*pb.Compare{{Key: []byte("lock"), Expect: &pb.Compare_Absent{Absent: true}}},
		Success:  []*pb.Op{{Op: &pb.Op_Put{Put: &pb.PutRequest{Key: []byte("lock"), Value: []byte("me")}}}},
	}}}
	if !h.apply(absent).(*pb.CommandResult).GetTxn().Succeeded || h.apply(absent).(*pb.CommandResult).GetTxn().Succeeded {
		t.Fatal("create-if-absent should succeed once")
	}
}

func TestReadsAtOlderRevisions(t *testing.T) {
	h := newHarness(t, t.TempDir())
	h.apply(put(0, 0, "k", "v1"))
	h.apply(put(0, 0, "k", "v2"))
	h.apply(&pb.Command{Op: &pb.Command_Delete{Delete: &pb.DeleteRequest{Key: []byte("k")}}})
	for rev, want := range map[uint64]string{1: "v1", 2: "v2", 3: "<absent>", 0: "<absent>"} {
		if got := h.value("k", rev); got != want {
			t.Fatalf("k@%d = %s, want %s", rev, got, want)
		}
	}
	if _, err := h.fsm.Get([]byte("k"), 99); err != ErrFutureRevision {
		t.Fatalf("future revision returned %v", err)
	}
}

func TestReplayAfterRestartIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	h := newHarness(t, dir)
	h.apply(put(1, 1, "k", "a"))
	h.apply(put(1, 2, "k", "b"))
	if err := h.fsm.Close(); err != nil {
		t.Fatal(err)
	}
	again := newHarness(t, dir)
	if again.fsm.Applied() != 2 {
		t.Fatalf("applied index %d after reopen, want 2", again.fsm.Applied())
	}
	data, _ := proto.Marshal(put(1, 1, "k", "a"))
	if r := again.fsm.Apply(&raft.Log{Index: 1, Type: raft.LogCommand, Data: data}); r != nil {
		t.Fatalf("replayed entry was applied again: %v", r)
	}
	if got := again.value("k", 0); got != "b" {
		t.Fatalf("k=%s after replay, want b", got)
	}
}

func TestSnapshotRestoresIntoAnEmptyNode(t *testing.T) {
	src := newHarness(t, t.TempDir())
	for i, key := range []string{"a", "b", "c"} {
		src.apply(put(9, uint64(i+1), key, key+key))
	}
	snap, err := src.fsm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := snap.(*snapshot).write(&buf); err != nil {
		t.Fatal(err)
	}
	dst := newHarness(t, t.TempDir())
	if err := dst.fsm.Restore(readCloser{&buf}); err != nil {
		t.Fatal(err)
	}
	if dst.fsm.Applied() != 3 || dst.value("b", 0) != "bb" {
		t.Fatalf("restored applied=%d b=%s", dst.fsm.Applied(), dst.value("b", 0))
	}
	data, _ := proto.Marshal(put(9, 3, "c", "zz"))
	if r := dst.fsm.Apply(&raft.Log{Index: 4, Type: raft.LogCommand, Data: data}); r.(*pb.CommandResult).GetPut().Revision != 3 {
		t.Fatalf("dedup table was not restored: %v", r)
	}
}

type readCloser struct{ *bytes.Buffer }

func (readCloser) Close() error { return nil }
