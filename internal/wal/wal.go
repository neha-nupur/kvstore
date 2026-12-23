package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"kvstore/internal/storagecrypto"
)

var (
	ErrCorruptRecord = errors.New("wal: corrupt record detected")
	ErrClosed        = errors.New("wal: log is closed")
)

const recordHeaderLen = 4 + 4

type Record struct {
	Offset int64
	Data   []byte
}

type WAL struct {
	mu       sync.Mutex
	dir      string
	file     *os.File
	writer   *bufio.Writer
	offset   int64
	closed   bool
	fsyncCnt uint64
	keyring  *storagecrypto.Keyring
}

func Open(dir string) (*WAL, error) {
	return OpenWithKeyring(dir, nil)
}

// OpenWithKeyring opens or creates wal.log with optional authenticated envelope
// encryption at rest while remaining compatible with legacy unencrypted records.
func OpenWithKeyring(dir string, kr *storagecrypto.Keyring) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "wal.log")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	w := &WAL{
		dir:     dir,
		file:    f,
		writer:  bufio.NewWriterSize(f, 64*1024),
		offset:  fi.Size(),
		keyring: kr,
	}
	return w, nil
}

func (w *WAL) Append(data []byte) (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, ErrClosed
	}

	payload := data
	if w.keyring != nil {
		enc, err := w.keyring.Encrypt(data, []byte("wal"))
		if err != nil {
			return 0, err
		}
		payload = enc
	}

	header := make([]byte, recordHeaderLen)
	binary.BigEndian.PutUint32(header[0:4], uint32(len(payload)))
	crc := crc32.ChecksumIEEE(payload)
	binary.BigEndian.PutUint32(header[4:8], crc)

	startOffset := w.offset
	if _, err := w.writer.Write(header); err != nil {
		return 0, err
	}
	if _, err := w.writer.Write(payload); err != nil {
		return 0, err
	}
	w.offset += int64(len(header) + len(payload))
	return startOffset, nil
}

func (w *WAL) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if err := w.writer.Flush(); err != nil {
		return err
	}
	w.fsyncCnt++
	return w.file.Sync()
}

func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.offset
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if err := w.writer.Flush(); err != nil {
		w.file.Close()
		return err
	}
	if err := w.file.Sync(); err != nil {
		w.file.Close()
		return err
	}
	return w.file.Close()
}

func Replay(dir string, fn func(rec Record) error) (int64, error) {
	return ReplayWithKeyring(dir, nil, fn)
}

// ReplayWithKeyring replays wal.log and transparently decrypts KVE1-enveloped
// records using kr while preserving compatibility with legacy plaintext records.
func ReplayWithKeyring(dir string, kr *storagecrypto.Keyring, fn func(rec Record) error) (int64, error) {
	path := filepath.Join(dir, "wal.log")
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	defer f.Close()

	r := bufio.NewReaderSize(f, 64*1024)
	var offset int64
	for {
		header := make([]byte, recordHeaderLen)
		n, err := io.ReadFull(r, header)
		if err == io.EOF {
			break
		}
		if err == io.ErrUnexpectedEOF || n < recordHeaderLen {
			break
		}
		if err != nil {
			return offset, err
		}
		length := binary.BigEndian.Uint32(header[0:4])
		wantCRC := binary.BigEndian.Uint32(header[4:8])

		data := make([]byte, length)
		n, err = io.ReadFull(r, data)
		if err != nil || uint32(n) != length {
			break
		}
		if crc32.ChecksumIEEE(data) != wantCRC {
			break
		}
		recData := data
		if storagecrypto.IsEncrypted(data) {
			plain, _, _, derr := kr.Decrypt(data, []byte("wal"))
			if derr != nil {
				return offset, derr
			}
			recData = plain
		}
		if fn != nil {
			if ferr := fn(Record{Offset: offset, Data: recData}); ferr != nil {
				return offset, ferr
			}
		}
		offset += int64(recordHeaderLen) + int64(length)
	}
	return offset, nil
}

func Truncate(dir string, keepBefore int64) error {
	path := filepath.Join(dir, "wal.log")
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return err
	}
	if keepBefore <= 0 || keepBefore >= fi.Size() {
		return nil
	}

	remaining := make([]byte, fi.Size()-keepBefore)
	if _, err := f.ReadAt(remaining, keepBefore); err != nil {
		return err
	}
	if err := f.Truncate(0); err != nil {
		return err
	}
	if _, err := f.WriteAt(remaining, 0); err != nil {
		return err
	}
	return f.Sync()
}

func RemoveAll(dir string) error {
	return os.RemoveAll(filepath.Join(dir, "wal.log"))
}
