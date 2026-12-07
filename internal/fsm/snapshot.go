package fsm

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"os"

	"github.com/hashicorp/raft"
	"github.com/krishnaa03/helios/internal/lsm"
)

const restoreBatch = 1024

type snapshot struct {
	fsm *FSM
	at  uint64
}

func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	if err := s.write(sink); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *snapshot) write(w io.Writer) error {
	s.fsm.mu.RLock()
	defer s.fsm.mu.RUnlock()
	out := bufio.NewWriterSize(w, 1<<20)
	var record []byte
	var failure error
	err := s.fsm.db.Scan(nil, nil, s.at, func(key, value []byte, version uint64) bool {
		record = binary.AppendUvarint(record[:0], uint64(len(key)))
		record = append(record, key...)
		record = binary.AppendUvarint(record, uint64(len(value)))
		record = append(record, value...)
		record = binary.AppendUvarint(record, version)
		_, failure = out.Write(record)
		return failure == nil
	})
	if err := errors.Join(err, failure); err != nil {
		return err
	}
	return out.Flush()
}

func (s *snapshot) Release() {}

func load(db *lsm.DB, r io.Reader) error {
	in := bufio.NewReaderSize(r, 1<<20)
	var batch lsm.Batch
	for {
		key, value, version, err := readRecord(in)
		if errors.Is(err, io.EOF) {
			return db.Apply(&batch)
		}
		if err != nil {
			return err
		}
		batch.Put(key, value, version)
		if batch.Len() >= restoreBatch {
			if err := db.Apply(&batch); err != nil {
				return err
			}
			batch = lsm.Batch{}
		}
	}
}

func readRecord(in *bufio.Reader) ([]byte, []byte, uint64, error) {
	key, err := readBytes(in)
	if err != nil {
		return nil, nil, 0, err
	}
	value, err := readBytes(in)
	if err != nil {
		return nil, nil, 0, unexpected(err)
	}
	version, err := binary.ReadUvarint(in)
	return key, value, version, unexpected(err)
}

func readBytes(in *bufio.Reader) ([]byte, error) {
	n, err := binary.ReadUvarint(in)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, n)
	_, err = io.ReadFull(in, buf)
	return buf, unexpected(err)
}

func unexpected(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

func resetDir(dir string) error {
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	return os.MkdirAll(dir, 0o755)
}
