package fsm

import (
	"bytes"
	"fmt"

	"github.com/krishnaa03/helios/internal/lsm"
	pb "github.com/krishnaa03/helios/proto/heliospb"
)

type pending struct {
	value   []byte
	version uint64
	deleted bool
}

type txn struct {
	db      *lsm.DB
	batch   lsm.Batch
	pending map[string]pending
}

func (t *txn) get(key []byte) ([]byte, uint64, bool) {
	if p, ok := t.pending[string(key)]; ok {
		return p.value, p.version, !p.deleted
	}
	value, version, ok, err := t.db.Get(key, lsm.MaxVersion)
	if err != nil {
		panic(fmt.Sprintf("helios: storage read failed: %v", err))
	}
	return value, version, ok
}

func (t *txn) put(key, value []byte, version uint64) {
	t.batch.Put(key, value, version)
	t.pending[string(key)] = pending{value: value, version: version}
}

func (t *txn) delete(key []byte, version uint64) {
	t.batch.Delete(key, version)
	t.pending[string(key)] = pending{version: version, deleted: true}
}

func (t *txn) execute(cmd *pb.Command, rev uint64) *pb.CommandResult {
	switch op := cmd.Op.(type) {
	case *pb.Command_Put:
		return &pb.CommandResult{Result: &pb.CommandResult_Put{Put: t.applyPut(op.Put, rev)}}
	case *pb.Command_Delete:
		return &pb.CommandResult{Result: &pb.CommandResult_Delete{Delete: t.applyDelete(op.Delete, rev)}}
	case *pb.Command_Txn:
		return &pb.CommandResult{Result: &pb.CommandResult_Txn{Txn: t.applyTxn(op.Txn, rev)}}
	}
	return &pb.CommandResult{}
}

func (t *txn) applyPut(req *pb.PutRequest, rev uint64) *pb.PutResponse {
	t.put(req.Key, req.Value, rev)
	return &pb.PutResponse{Revision: rev}
}

func (t *txn) applyDelete(req *pb.DeleteRequest, rev uint64) *pb.DeleteResponse {
	_, _, found := t.get(req.Key)
	if found {
		t.delete(req.Key, rev)
	}
	return &pb.DeleteResponse{Revision: rev, Deleted: found}
}

func (t *txn) applyGet(req *pb.GetRequest, rev uint64) *pb.GetResponse {
	value, version, found := t.get(req.Key)
	if !found {
		return &pb.GetResponse{Revision: rev}
	}
	return &pb.GetResponse{Found: true, Revision: rev, Kv: &pb.KeyValue{Key: req.Key, Value: value, ModRevision: version}}
}

func (t *txn) applyTxn(req *pb.TxnRequest, rev uint64) *pb.TxnResponse {
	succeeded := true
	for _, c := range req.Compares {
		succeeded = succeeded && t.holds(c)
	}
	ops := req.Failure
	if succeeded {
		ops = req.Success
	}
	resp := &pb.TxnResponse{Succeeded: succeeded, Revision: rev}
	for _, op := range ops {
		resp.Results = append(resp.Results, t.applyOp(op, rev))
	}
	return resp
}

func (t *txn) applyOp(op *pb.Op, rev uint64) *pb.OpResult {
	switch o := op.Op.(type) {
	case *pb.Op_Put:
		return &pb.OpResult{Result: &pb.OpResult_Put{Put: t.applyPut(o.Put, rev)}}
	case *pb.Op_Delete:
		return &pb.OpResult{Result: &pb.OpResult_Delete{Delete: t.applyDelete(o.Delete, rev)}}
	case *pb.Op_Get:
		return &pb.OpResult{Result: &pb.OpResult_Get{Get: t.applyGet(o.Get, rev)}}
	}
	return &pb.OpResult{}
}

func (t *txn) holds(c *pb.Compare) bool {
	value, version, found := t.get(c.Key)
	switch e := c.Expect.(type) {
	case *pb.Compare_Value:
		return found && bytes.Equal(value, e.Value)
	case *pb.Compare_ModRevision:
		return found && version == e.ModRevision
	case *pb.Compare_Absent:
		return found != e.Absent
	}
	return false
}
