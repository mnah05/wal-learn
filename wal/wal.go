package tinywal

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"os"
)

// Op types — exported so callers can switch on them in Replay.
const (
	OpPut    byte = 1
	OpDelete byte = 2
)

// unexported aliases used internally
const (
	opPut    = OpPut
	opDelete = OpDelete
)

// entry wire format:
// | type(1) | keyLen(2) | valLen(2) | key | val | crc32(4) |
//
// For Delete, valLen is always 0.

// WAL is an append-only write-ahead log.
type WAL struct {
	f            *os.File
	snapshotPath string
}

func Open(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	return &WAL{f: f, snapshotPath: path + ".snap"}, nil
}

func (w *WAL) Put(key, value string) error {
	return w.write(opPut, []byte(key), []byte(value))
}

func (w *WAL) Delete(key string) error {
	return w.write(opDelete, []byte(key), nil)
}

// Replay reads the log from the beginning and calls fn for each valid record.
// fn receives the op type ('P' or 'D'), key, and value.
// Stops at the first corrupt or torn entry — everything before it is safe
func (w *WAL) Replay(fn func(op byte, key string, val string)) error {
	if _, err := w.f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	hdr := make([]byte, 5)
	for {
		if _, err := io.ReadFull(w.f, hdr); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			return err
		}

		//extractign meta data
		opType := hdr[0]
		keyLen := binary.LittleEndian.Uint16(hdr[1:3])
		valLen := binary.LittleEndian.Uint16(hdr[3:5])
		payload := make([]byte, keyLen+valLen)
		if _, err := io.ReadFull(w.f, payload); err != nil {
			return nil
		}

		var storedCRC uint32 //extracting 4-bytes checksum to verify
		if err := binary.Read(w.f, binary.LittleEndian, &storedCRC); err != nil {
			return nil
		}
		//created new checksum to compare with stored one
		h := crc32.NewIEEE()
		h.Write(hdr)
		h.Write(payload)
		if h.Sum32() != storedCRC {
			return nil
		}
		key := string(payload[:keyLen])
		val := string(payload[keyLen:])
		fn(opType, key, val)
	}
}

func (w *WAL) Checkpoint(store map[string]string) error {
	data, err := json.Marshal(store)
	if err != nil {
		return err
	}

	tmpPath := w.snapshotPath + ".tmp"
	f, err := os.Create(tmpPath)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, w.snapshotPath); err != nil {
		return err
	}

	if err := w.f.Truncate(0); err != nil {
		return err
	}
	_, err = w.f.Seek(0, io.SeekStart)
	return err
}

func (w *WAL) Close() error {
	if err := w.f.Sync(); err != nil {
		return err
	}
	return w.f.Close()
}

// write serialises one record and fsyncs it.
// So the job of write is:
// Build that header (5 bytes)
// Compute a checksum over everything
// Assemble it all into one buffer
// Write to disk + fsync
func (w *WAL) write(op byte, key, val []byte) error {
	hdr := make([]byte, 5)
	hdr[0] = op
	binary.LittleEndian.PutUint16(hdr[1:3], uint16(len(key)))
	binary.LittleEndian.PutUint16(hdr[3:5], uint16(len(val)))

	h := crc32.NewIEEE()
	h.Write(hdr)
	h.Write(key)
	h.Write(val)
	checkSum := h.Sum32()

	buf := make([]byte, 0, 5+len(key)+len(val)+4)
	buf = append(buf, hdr...)
	buf = append(buf, key...)
	buf = append(buf, val...)
	buf = binary.LittleEndian.AppendUint32(buf, checkSum)

	if _, err := w.f.Write(buf); err != nil {
		return err
	}
	return w.f.Sync()
}
