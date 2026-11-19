package raft

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func ents(term uint64, from, to uint64) []Entry {
	var out []Entry
	for i := from; i <= to; i++ {
		out = append(out, Entry{Term: term, Index: i, Data: []byte{byte(i)}})
	}
	return out
}

func reopen(t *testing.T, fs *FileStorage, dir string) *FileStorage {
	t.Helper()
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	fs2, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	return fs2
}

func TestFileStorageRoundTripAndSuffixReplace(t *testing.T) {
	dir := t.TempDir()
	fs, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	fs.SetHardState(HardState{Term: 3, Vote: 2})
	fs.Append(ents(1, 1, 5))
	fs.Append(ents(3, 4, 6)) // replaces 4 and 5
	if err := fs.Sync(); err != nil {
		t.Fatal(err)
	}
	fs = reopen(t, fs, dir)
	hs, snap, got, _ := fs.Load()
	if hs != (HardState{Term: 3, Vote: 2}) || snap.Index != 0 {
		t.Fatalf("hardstate %+v snap %+v", hs, snap)
	}
	want := append(ents(1, 1, 3), ents(3, 4, 6)...)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("log after replay:\n got %+v\nwant %+v", got, want)
	}
	fs.Close()
}

func TestFileStorageCutsTornTail(t *testing.T) {
	dir := t.TempDir()
	fs, _ := OpenFileStorage(dir)
	fs.Append(ents(1, 1, 3))
	fs.Sync()
	fs.Append(ents(1, 4, 4))
	fs.Sync()
	fs.Close()
	// Simulate a crash in the middle of writing the second record: chop
	// its last bytes off.
	p := filepath.Join(dir, "wal")
	b, _ := os.ReadFile(p)
	os.WriteFile(p, b[:len(b)-3], 0o644)

	fs, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	_, _, got, _ := fs.Load()
	if !reflect.DeepEqual(got, ents(1, 1, 3)) {
		t.Fatalf("got %+v", got)
	}
	if fs.TornTailCut == 0 {
		t.Fatal("torn tail not reported")
	}
	// Appending after the cut must produce a readable WAL.
	fs.Append(ents(2, 4, 5))
	fs.Sync()
	fs = reopen(t, fs, dir)
	_, _, got, _ = fs.Load()
	if want := append(ents(1, 1, 3), ents(2, 4, 5)...); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v want %+v", got, want)
	}
	fs.Close()
}

func TestFileStorageSnapshotCompacts(t *testing.T) {
	dir := t.TempDir()
	fs, _ := OpenFileStorage(dir)
	fs.Append(ents(1, 1, 10))
	fs.Sync()
	if err := fs.SaveSnapshot(Snapshot{Index: 7, Term: 1, Data: []byte("state@7")}, 8); err != nil {
		t.Fatal(err)
	}
	fs.Append(ents(2, 11, 12))
	fs.Sync()
	fs = reopen(t, fs, dir)
	_, snap, got, _ := fs.Load()
	if snap.Index != 7 || string(snap.Data) != "state@7" {
		t.Fatalf("snap %+v", snap)
	}
	if want := append(ents(1, 8, 10), ents(2, 11, 12)...); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v want %+v", got, want)
	}
	// A snapshot whose term disagrees with the log drops the whole log
	// (installing a leader's snapshot over a divergent follower log).
	fs.SaveSnapshot(Snapshot{Index: 9, Term: 5}, 10)
	fs = reopen(t, fs, dir)
	_, _, got, _ = fs.Load()
	if len(got) != 0 {
		t.Fatalf("expected empty log, got %+v", got)
	}
	fs.Close()
}

func TestMemStorageCrashKeepsOnlySynced(t *testing.T) {
	m := NewMemStorage()
	m.SetHardState(HardState{Term: 1, Vote: 1})
	m.Append(ents(1, 1, 2))
	m.Sync()
	m.SetHardState(HardState{Term: 2, Vote: 3})
	m.Append(ents(2, 3, 3))
	m.Crash()
	hs, _, got, _ := m.Load()
	if hs.Term != 1 || len(got) != 2 {
		t.Fatalf("after crash: %+v %+v", hs, got)
	}
}
