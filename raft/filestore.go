package raft

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"time"
)

// FileStorage keeps a node's state in one directory:
//
//	hardstate  term and vote; replaced atomically (write temp, fsync, rename)
//	snapshot   latest snapshot; replaced atomically
//	wal        append-only log of entry batches, each [len][crc32c][json]
//
// A batch that replaces a suffix of the log is just appended; replay applies
// batches in order with the same replace-the-suffix rule, so the newest write
// wins. A torn final record (crash mid-write) fails its checksum and is cut
// off on open. After a snapshot the WAL is rewritten with only the entries
// that follow it.
type FileStorage struct {
	dir  string
	wal  *os.File
	w    *bufio.Writer
	hs   HardState
	snap Snapshot
	ents []Entry // mirror of the stored entries after snap

	hsDirty  bool
	walDirty bool

	// For metrics.
	Syncs        uint64
	LastSync     time.Duration
	TornTailCut  int64 // bytes discarded from the WAL tail on open
	SyncObserver func(time.Duration)
}

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// OpenFileStorage opens (or creates) the storage in dir.
func OpenFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	fs := &FileStorage{dir: dir}
	if b, err := os.ReadFile(fs.path("hardstate")); err == nil {
		if err := json.Unmarshal(b, &fs.hs); err != nil {
			return nil, fmt.Errorf("hardstate: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if b, err := os.ReadFile(fs.path("snapshot")); err == nil {
		if len(b) < 4 || crc32.Checksum(b[4:], crcTable) != binary.BigEndian.Uint32(b) {
			return nil, fmt.Errorf("snapshot file is corrupt")
		}
		if err := json.Unmarshal(b[4:], &fs.snap); err != nil {
			return nil, fmt.Errorf("snapshot: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err := fs.replay(); err != nil {
		return nil, err
	}
	return fs, nil
}

func (fs *FileStorage) path(name string) string { return filepath.Join(fs.dir, name) }

func (fs *FileStorage) replay() error {
	f, err := os.OpenFile(fs.path("wal"), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	r := bufio.NewReader(f)
	var off int64
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			break
		}
		n := binary.BigEndian.Uint32(hdr[:4])
		sum := binary.BigEndian.Uint32(hdr[4:])
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			break
		}
		if crc32.Checksum(payload, crcTable) != sum {
			break
		}
		var batch []Entry
		if err := json.Unmarshal(payload, &batch); err != nil {
			break
		}
		fs.applyBatch(batch)
		off += 8 + int64(n)
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	if st.Size() > off {
		// Torn or corrupt tail: everything after the last good record goes.
		fs.TornTailCut = st.Size() - off
		if err := f.Truncate(off); err != nil {
			f.Close()
			return err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return err
		}
	} else {
		fs.TornTailCut = 0
	}
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		f.Close()
		return err
	}
	fs.wal = f
	fs.w = bufio.NewWriterSize(f, 64<<10)
	return nil
}

// applyBatch applies a WAL batch to the mirror during replay.
func (fs *FileStorage) applyBatch(batch []Entry) {
	var keep []Entry
	for _, e := range batch {
		if e.Index > fs.snap.Index {
			keep = append(keep, e)
		}
	}
	if len(keep) == 0 {
		return
	}
	if out, err := spliceEntries(fs.snap, fs.ents, keep); err == nil {
		fs.ents = out
	}
}

func (fs *FileStorage) Load() (HardState, Snapshot, []Entry, error) {
	return fs.hs, fs.snap, append([]Entry(nil), fs.ents...), nil
}

func (fs *FileStorage) SetHardState(hs HardState) error {
	if hs != fs.hs {
		fs.hs = hs
		fs.hsDirty = true
	}
	return nil
}

func (fs *FileStorage) Append(ents []Entry) error {
	if len(ents) == 0 {
		return nil
	}
	out, err := spliceEntries(fs.snap, fs.ents, ents)
	if err != nil {
		return err
	}
	fs.ents = out
	return fs.writeRecord(ents)
}

func (fs *FileStorage) writeRecord(ents []Entry) error {
	payload, err := json.Marshal(ents)
	if err != nil {
		return err
	}
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(hdr[4:], crc32.Checksum(payload, crcTable))
	if _, err := fs.w.Write(hdr[:]); err != nil {
		return err
	}
	_, err = fs.w.Write(payload)
	fs.walDirty = true
	return err
}

// SaveSnapshot writes the snapshot durably, then rewrites the WAL without
// the entries it covers. Both steps are atomic renames, and a crash between
// them is harmless: on open, WAL entries at or below the snapshot are ignored.
func (fs *FileStorage) SaveSnapshot(snap Snapshot, keepFrom uint64) error {
	// Anything buffered belongs in the old WAL before it's replaced.
	if err := fs.w.Flush(); err != nil {
		return err
	}
	b, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	buf := make([]byte, 4+len(b))
	binary.BigEndian.PutUint32(buf, crc32.Checksum(b, crcTable))
	copy(buf[4:], b)
	if err := writeAtomic(fs.path("snapshot"), buf); err != nil {
		return err
	}
	// Entries retained behind the snapshot only help catch-up while the
	// process runs; replay keeps just what follows the snapshot.
	fs.ents = compactEntries(fs.ents, snap, snap.Index+1)
	fs.snap = snap

	// Rewrite the WAL.
	if err := fs.wal.Close(); err != nil {
		return err
	}
	tmp := fs.path("wal.tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	fs.wal, fs.w = f, bufio.NewWriterSize(f, 64<<10)
	if len(fs.ents) > 0 {
		if err := fs.writeRecord(fs.ents); err != nil {
			return err
		}
	}
	if err := fs.w.Flush(); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, fs.path("wal")); err != nil {
		return err
	}
	f, err = os.OpenFile(fs.path("wal"), os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	fs.wal, fs.w = f, bufio.NewWriterSize(f, 64<<10)
	fs.walDirty = false
	return nil
}

// Sync makes everything written so far durable.
func (fs *FileStorage) Sync() error {
	if !fs.walDirty && !fs.hsDirty {
		return nil
	}
	start := time.Now()
	if fs.walDirty {
		if err := fs.w.Flush(); err != nil {
			return err
		}
		if err := fs.wal.Sync(); err != nil {
			return err
		}
		fs.walDirty = false
	}
	if fs.hsDirty {
		b, _ := json.Marshal(fs.hs)
		if err := writeAtomic(fs.path("hardstate"), b); err != nil {
			return err
		}
		fs.hsDirty = false
	}
	fs.Syncs++
	fs.LastSync = time.Since(start)
	if fs.SyncObserver != nil {
		fs.SyncObserver(fs.LastSync)
	}
	return nil
}

// Close flushes and closes the WAL (without fsync: a clean shutdown should
// call Sync first).
func (fs *FileStorage) Close() error {
	if fs.wal == nil {
		return nil
	}
	fs.w.Flush()
	return fs.wal.Close()
}

func writeAtomic(path string, b []byte) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// On POSIX this should be followed by an fsync of the directory; Go
	// can't open a directory for that on Windows, so it's done where possible.
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	syncDir(filepath.Dir(path))
	return nil
}

func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync() // fails harmlessly on Windows
	d.Close()
}
