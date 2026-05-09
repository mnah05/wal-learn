package tinywal

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"os"
)

// OpPut marks a key-value upsert in the log.
// OpDelete marks a key deletion. Its value length is always 0 on disk.
const (
	OpPut    byte = 1
	OpDelete byte = 2
)

// unexported aliases keep the write helper decoupled from exported constants
// so callers can safely rename the exported names without breaking internals.
const (
	opPut    = OpPut
	opDelete = OpDelete
)

// On-disk entry layout (little-endian):
//
//	+--------+--------+--------+-------+-------+------------+
//	| op(1)  | keyLen | valLen | key…  | val…  | crc32(4)   |
//	+--------+--------+--------+-------+-------+------------+
//
// A Delete entry stores no value bytes (valLen == 0).
// The CRC32 covers the 5-byte header + key + value.

// WAL is an append-only write-ahead log that provides crash-safe,
// sequential persistence of key-value mutations.
type WAL struct {
	f            *os.File
	snapshotPath string
}

// Open opens (or creates) the WAL file at path and returns a ready-to-use WAL.
// The snapshot companion file is named path + ".snap".
func Open(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	return &WAL{f: f, snapshotPath: path + ".snap"}, nil
}

// Put appends an upsert record for the given key-value pair to the log
// and fsyncs the file to guarantee durability.
func (w *WAL) Put(key, value string) error {
	return w.write(opPut, []byte(key), []byte(value))
}

// Delete appends a deletion record for key to the log and fsyncs the file.
func (w *WAL) Delete(key string) error {
	return w.write(opDelete, []byte(key), nil)
}

// Replay scans the entire WAL from the beginning, calling fn for every
// valid, non-corrupt entry. It stops at the first torn or corrupt record;
// everything before it is guaranteed safe.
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

		opType := hdr[0]
		keyLen := binary.LittleEndian.Uint16(hdr[1:3])
		valLen := binary.LittleEndian.Uint16(hdr[3:5])
		payload := make([]byte, keyLen+valLen)
		if _, err := io.ReadFull(w.f, payload); err != nil {
			return nil
		}

		var storedCRC uint32
		if err := binary.Read(w.f, binary.LittleEndian, &storedCRC); err != nil {
			return nil
		}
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

// Checkpoint atomically persists the provided in-memory store as a JSON
// snapshot, then truncates the WAL so subsequent replays start fresh.
// This prevents the log from growing unbounded.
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

// Close syncs pending writes to disk and closes the underlying WAL file.
func (w *WAL) Close() error {
	if err := w.f.Sync(); err != nil {
		return err
	}
	return w.f.Close()
}

// write serialises a single entry (header + key + value + CRC32),
// appends it to the log file, and issues an fsync for durability.
// CRC32 is computed over the header and payload so Replay can detect
// torn writes or corruption.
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
