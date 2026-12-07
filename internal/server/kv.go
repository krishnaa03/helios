package server

import (
	"context"
	"errors"
	"time"

	"github.com/hashicorp/raft"
	"github.com/krishnaa03/helios/internal/fsm"
	pb "github.com/krishnaa03/helios/proto/heliospb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	LeaderHeader   = "helios-leader"
	maxKeySize     = 4 << 10
	maxValueSize   = 1 << 20
	maxRangeLimit  = 10_000
	defaultTimeout = 5 * time.Second
)

func (n *Node) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	if err := validateWrite(req.Key, req.Value); err != nil {
		return nil, err
	}
	result, err := n.propose(ctx, &pb.Command{Op: &pb.Command_Put{Put: req}})
	return result.GetPut(), err
}

func (n *Node) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	if err := validateKey(req.Key); err != nil {
		return nil, err
	}
	result, err := n.propose(ctx, &pb.Command{Op: &pb.Command_Delete{Delete: req}})
	return result.GetDelete(), err
}

func (n *Node) Txn(ctx context.Context, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	if err := validateTxn(req); err != nil {
		return nil, err
	}
	result, err := n.propose(ctx, &pb.Command{Op: &pb.Command_Txn{Txn: req}})
	return result.GetTxn(), err
}

func (n *Node) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	if err := validateKey(req.Key); err != nil {
		return nil, err
	}
	if err := n.readBarrier(ctx, req.Serializable); err != nil {
		return nil, err
	}
	resp, err := n.fsm.Get(req.Key, req.Revision)
	return resp, fsmError(err)
}

func (n *Node) Range(ctx context.Context, req *pb.RangeRequest) (*pb.RangeResponse, error) {
	if req.Limit > maxRangeLimit {
		return nil, status.Errorf(codes.InvalidArgument, "limit above %d", maxRangeLimit)
	}
	if err := n.readBarrier(ctx, req.Serializable); err != nil {
		return nil, err
	}
	limit := int(req.Limit)
	if limit == 0 {
		limit = maxRangeLimit
	}
	resp, err := n.fsm.Range(req.Start, req.End, req.Revision, limit)
	return resp, fsmError(err)
}

func (n *Node) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	leaderID, leaderAddr := n.leaderAddr()
	return &pb.StatusResponse{
		Id:           n.cfg.ID,
		State:        n.raft.State().String(),
		LeaderId:     leaderID,
		LeaderAddr:   leaderAddr,
		Term:         n.raft.CurrentTerm(),
		AppliedIndex: n.raft.AppliedIndex(),
		CommitIndex:  n.raft.CommitIndex(),
	}, nil
}

func (n *Node) propose(ctx context.Context, cmd *pb.Command) (*pb.CommandResult, error) {
	if n.raft.State() != raft.Leader {
		return nil, n.notLeader(ctx)
	}
	data, err := proto.Marshal(cmd)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	future := n.raft.Apply(data, timeoutOf(ctx))
	if err := future.Error(); err != nil {
		return nil, n.raftError(ctx, err)
	}
	switch r := future.Response().(type) {
	case *pb.CommandResult:
		return r, nil
	case error:
		return nil, fsmError(r)
	}
	return nil, status.Error(codes.Internal, "unexpected apply result")
}

func (n *Node) readBarrier(ctx context.Context, serializable bool) error {
	if serializable {
		return nil
	}
	if n.raft.State() != raft.Leader {
		return n.notLeader(ctx)
	}
	if n.readyTerm.Load() != n.raft.CurrentTerm() {
		return status.Error(codes.Unavailable, "leader has not applied its predecessors' entries yet")
	}
	if err := n.raft.VerifyLeader().Error(); err != nil {
		return n.raftError(ctx, err)
	}
	return nil
}

func (n *Node) notLeader(ctx context.Context) error {
	_, addr := n.leaderAddr()
	_ = grpc.SetTrailer(ctx, metadata.Pairs(LeaderHeader, addr))
	return status.Error(codes.Unavailable, "not the leader")
}

func (n *Node) raftError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipLost), errors.Is(err, raft.ErrLeadershipTransferInProgress):
		return n.notLeader(ctx)
	case errors.Is(err, raft.ErrEnqueueTimeout), errors.Is(err, raft.ErrRaftShutdown):
		return status.Error(codes.Unavailable, err.Error())
	}
	return status.Error(codes.Internal, err.Error())
}

func fsmError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, fsm.ErrStaleRequest):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, fsm.ErrFutureRevision), errors.Is(err, fsm.ErrCompacted):
		return status.Error(codes.OutOfRange, err.Error())
	}
	return status.Error(codes.Internal, err.Error())
}

func timeoutOf(ctx context.Context) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return defaultTimeout
	}
	return max(time.Until(deadline), time.Millisecond)
}

func validateKey(key []byte) error {
	if len(key) == 0 || len(key) > maxKeySize || key[0] == 0 {
		return status.Errorf(codes.InvalidArgument, "keys must be 1-%d bytes and must not start with 0x00", maxKeySize)
	}
	return nil
}

func validateWrite(key, value []byte) error {
	if len(value) > maxValueSize {
		return status.Errorf(codes.InvalidArgument, "values must be at most %d bytes", maxValueSize)
	}
	return validateKey(key)
}

func validateTxn(req *pb.TxnRequest) error {
	for _, c := range req.Compares {
		if err := validateKey(c.Key); err != nil {
			return err
		}
	}
	for _, branch := range [][]*pb.Op{req.Success, req.Failure} {
		if err := validateBranch(branch); err != nil {
			return err
		}
	}
	return nil
}

func validateBranch(ops []*pb.Op) error {
	written := map[string]bool{}
	for _, op := range ops {
		key, err := validateOp(op)
		if err != nil {
			return err
		}
		if key != "" && written[key] {
			return status.Error(codes.InvalidArgument, "a transaction branch may write each key once")
		}
		written[key] = key != ""
	}
	return nil
}

func validateOp(op *pb.Op) (string, error) {
	switch o := op.Op.(type) {
	case *pb.Op_Put:
		return string(o.Put.Key), validateWrite(o.Put.Key, o.Put.Value)
	case *pb.Op_Delete:
		return string(o.Delete.Key), validateKey(o.Delete.Key)
	case *pb.Op_Get:
		return "", validateKey(o.Get.Key)
	}
	return "", status.Error(codes.InvalidArgument, "empty op")
}
