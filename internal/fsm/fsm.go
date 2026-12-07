package fsm

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/hashicorp/raft"
	"github.com/krishnaa03/helios/internal/lsm"
	pb "github.com/krishnaa03/helios/proto/heliospb"
	"google.golang.org/protobuf/proto"
)

var (
	ErrStaleRequest   = errors.New("stale request: the client already sent a newer one")
	ErrFutureRevision = errors.New("revision is newer than the store")
	ErrCompacted      = errors.New("revision has been compacted")

	appliedKey  = []byte("\x00meta/applied")
	dedupPrefix = []byte("\x00dedup/")
	dedupEnd    = []byte("\x00dedup0")
	UserStart   = []byte{0x01}
)

type Options struct {
	Dir    string
	Retain uint64
}

type session struct {
	seq    uint64
	result *pb.CommandResult
}

type FSM struct {
	opts     Options
	mu       sync.RWMutex
	db       *lsm.DB
	applied  atomic.Uint64
	sessions map[uint64]session
}

func Open(opts Options) (*FSM, error) {
	if opts.Retain == 0 {
		opts.Retain = 1 << 20
	}
	f := &FSM{opts: opts}
	if err := f.open(); err != nil {
		return nil, err
	}
	return f, nil
}

func (f *FSM) open() error {
	db, err := lsm.Open(lsm.Options{Dir: f.opts.Dir})
	if err != nil {
		return err
	}
	f.db = db
	return f.loadMeta()
}

func (f *FSM) loadMeta() error {
	value, _, _, err := f.db.Get(appliedKey, lsm.MaxVersion)
	if err != nil {
		return err
	}
	f.applied.Store(decodeUint(value))
	f.sessions = map[uint64]session{}
	return f.db.Scan(dedupPrefix, dedupEnd, lsm.MaxVersion, func(key, value []byte, _ uint64) bool {
		f.sessions[binary.BigEndian.Uint64(key[len(dedupPrefix):])] = decodeSession(value)
		return true
	})
}

func (f *FSM) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.db.Close()
}

func (f *FSM) Applied() uint64 {
	return f.applied.Load()
}

func (f *FSM) Stats() lsm.Stats {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.db.Stats()
}

func (f *FSM) Apply(log *raft.Log) any {
	return f.ApplyBatch([]*raft.Log{log})[0]
}

func (f *FSM) ApplyBatch(logs []*raft.Log) []any {
	f.mu.RLock()
	defer f.mu.RUnlock()
	results := make([]any, len(logs))
	tx := &txn{db: f.db, pending: map[string]pending{}}
	last := logs[len(logs)-1].Index
	for i, log := range logs {
		if log.Type == raft.LogCommand && log.Index > f.applied.Load() {
			results[i] = f.applyCommand(tx, log)
		}
	}
	if last <= f.applied.Load() {
		return results
	}
	tx.batch.Put(appliedKey, encodeUint(last), last)
	if err := f.db.Apply(&tx.batch); err != nil {
		panic(fmt.Sprintf("helios: storage failed while applying index %d: %v", last, err))
	}
	f.applied.Store(last)
	if last > f.opts.Retain {
		f.db.SetWatermark(last - f.opts.Retain)
	}
	return results
}

func (f *FSM) applyCommand(tx *txn, log *raft.Log) any {
	var cmd pb.Command
	if err := proto.Unmarshal(log.Data, &cmd); err != nil {
		return err
	}
	id, seq := sessionOf(&cmd)
	if cached, ok := f.cached(id, seq); ok {
		return cached
	}
	result := tx.execute(&cmd, log.Index)
	if id != 0 {
		f.sessions[id] = session{seq: seq, result: result}
		tx.batch.Put(dedupKey(id), encodeSession(seq, result), log.Index)
	}
	return result
}

func (f *FSM) cached(id, seq uint64) (any, bool) {
	last, ok := f.sessions[id]
	if id == 0 || !ok || seq > last.seq {
		return nil, false
	}
	if seq == last.seq {
		return last.result, true
	}
	return ErrStaleRequest, true
}

func (f *FSM) Get(key []byte, revision uint64) (*pb.GetResponse, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	at, err := f.readAt(revision)
	if err != nil {
		return nil, err
	}
	value, version, ok, err := f.db.Get(key, at)
	if err != nil || !ok {
		return &pb.GetResponse{Revision: at}, err
	}
	return &pb.GetResponse{Found: true, Revision: at, Kv: &pb.KeyValue{Key: key, Value: value, ModRevision: version}}, nil
}

func (f *FSM) Range(start, end []byte, revision uint64, limit int) (*pb.RangeResponse, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	at, err := f.readAt(revision)
	if err != nil {
		return nil, err
	}
	if len(start) == 0 || start[0] == 0 {
		start = UserStart
	}
	resp := &pb.RangeResponse{Revision: at}
	err = f.db.Scan(start, end, at, func(key, value []byte, version uint64) bool {
		if limit > 0 && len(resp.Kvs) == limit {
			resp.More = true
			return false
		}
		resp.Kvs = append(resp.Kvs, &pb.KeyValue{Key: clone(key), Value: clone(value), ModRevision: version})
		return true
	})
	return resp, err
}

func (f *FSM) readAt(revision uint64) (uint64, error) {
	current := f.applied.Load()
	if revision == 0 {
		return current, nil
	}
	if revision > current {
		return 0, ErrFutureRevision
	}
	if current > f.opts.Retain && revision < current-f.opts.Retain {
		return 0, ErrCompacted
	}
	return revision, nil
}

func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	if err := f.db.Sync(); err != nil {
		return nil, err
	}
	return &snapshot{fsm: f, at: f.applied.Load()}, nil
}

func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.db.Close(); err != nil {
		return err
	}
	if err := resetDir(f.opts.Dir); err != nil {
		return err
	}
	if err := f.open(); err != nil {
		return err
	}
	if err := load(f.db, rc); err != nil {
		return err
	}
	if err := f.db.Sync(); err != nil {
		return err
	}
	return f.loadMeta()
}

func sessionOf(cmd *pb.Command) (uint64, uint64) {
	var s *pb.Session
	switch op := cmd.Op.(type) {
	case *pb.Command_Put:
		s = op.Put.GetSession()
	case *pb.Command_Delete:
		s = op.Delete.GetSession()
	case *pb.Command_Txn:
		s = op.Txn.GetSession()
	}
	return s.GetClientId(), s.GetSeq()
}

func dedupKey(id uint64) []byte {
	return binary.BigEndian.AppendUint64(append([]byte{}, dedupPrefix...), id)
}

func encodeSession(seq uint64, result *pb.CommandResult) []byte {
	data, _ := proto.Marshal(result)
	return append(binary.AppendUvarint(nil, seq), data...)
}

func decodeSession(value []byte) session {
	seq, n := binary.Uvarint(value)
	result := &pb.CommandResult{}
	_ = proto.Unmarshal(value[n:], result)
	return session{seq: seq, result: result}
}

func encodeUint(v uint64) []byte {
	return binary.BigEndian.AppendUint64(nil, v)
}

func decodeUint(b []byte) uint64 {
	if len(b) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}

func clone(b []byte) []byte {
	return append([]byte{}, b...)
}
