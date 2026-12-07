package lsm

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
)

const walHeader = 8

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type walWriter struct {
	file *os.File
	buf  *bufio.Writer
	id   uint64
}

func walPath(dir string, id uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.wal", id))
}

func createWAL(dir string, id uint64) (*walWriter, error) {
	f, err := os.OpenFile(walPath(dir, id), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &walWriter{file: f, buf: bufio.NewWriterSize(f, 1<<20), id: id}, nil
}

func (w *walWriter) append(payload []byte) error {
	var header [walHeader]byte
	binary.LittleEndian.PutUint32(header[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(header[4:8], crc32.Checksum(payload, castagnoli))
	if _, err := w.buf.Write(header[:]); err != nil {
		return err
	}
	_, err := w.buf.Write(payload)
	return err
}

func (w *walWriter) flush() error {
	return w.buf.Flush()
}

func (w *walWriter) sync() error {
	return w.file.Sync()
}

func (w *walWriter) close() error {
	if err := w.flush(); err != nil {
		return err
	}
	if err := w.sync(); err != nil {
		return err
	}
	return w.file.Close()
}

func replayWAL(path string, apply func(*Batch)) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	for len(data) >= walHeader {
		size := int(binary.LittleEndian.Uint32(data[0:4]))
		if len(data) < walHeader+size {
			return nil
		}
		payload := data[walHeader : walHeader+size]
		if crc32.Checksum(payload, castagnoli) != binary.LittleEndian.Uint32(data[4:8]) {
			return nil
		}
		batch, err := decodeBatch(payload)
		if err != nil {
			return nil
		}
		apply(batch)
		data = data[walHeader+size:]
	}
	return nil
}
