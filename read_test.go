package lake

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/storage"
	"github.com/hkloudou/lake/v3/storage/mem"
)

func TestFillBodies_CanceledContextDoesNotHang(t *testing.T) {
	c := newDeadClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan error, 1)
	go func() {
		done <- c.fillBodies(ctx, []index.DeltaInfo{{
			TsSeq: index.TimeSeqID{Timestamp: 1700000000, SeqID: 1},
			URI:   "mem://data/missing.dat",
		}})
	}()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("fillBodies hung after context cancellation")
	}
}

// TestReadBytesMutationDoesNotCorruptSnapshot pins the isolation between the
// bytes ReadBytes hands the caller and the bytes the async snapshot save
// persists: the caller owns its slice and may mutate it immediately, and the
// snapshot must still capture the original merged document. (A shared slice
// here once meant a caller mutation could persist a corrupt snapshot, which
// then poisoned every later read of the catalog.)
func TestReadBytesMutationDoesNotCorruptSnapshot(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	const doc = `{"name":"Alice"}`
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, doc)

	list := c.List(ctx, "users")
	if list.Err != nil {
		t.Fatalf("List: %v", list.Err)
	}
	got, err := ReadBytes(ctx, list)
	if err != nil {
		t.Fatalf("ReadBytes: %v", err)
	}
	// Caller mutates its result right away, while the snapshot save may still
	// be running in the background.
	for i := range got {
		got[i] = 'X'
	}

	var snap *SnapInfo
	if !waitFor(func() bool { snap, _ = liveSnap(ctx, c, "users"); return snap != nil }) {
		t.Fatal("snapshot was not indexed within timeout")
	}
	_, _, path, err := objkey.ParseURI(snap.URI)
	if err != nil {
		t.Fatalf("parse snap URI %q: %v", snap.URI, err)
	}
	data, err := store.Bucket("snaps").Get(ctx, path)
	if err != nil {
		t.Fatalf("fetch snap object: %v", err)
	}
	if string(data) != doc {
		t.Fatalf("snapshot content corrupted by caller mutation: got %q, want %q", data, doc)
	}
}

// TestPoisonBodyFailsLoudly pins the contract for a body Lake never
// inspects: a client uploads garbage to its presigned location, Notify
// records the delta, and the read must FAIL with the offending delta
// identified — not silently splice the garbage into the merged document and
// then persist that corruption as the catalog's snapshot (which would poison
// every later read).
func TestPoisonBodyFailsLoudly(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	// The "upload": invalid JSON, exactly what a buggy or malicious client
	// can put at the presigned URL.
	h := writeDelta(t, c, store, "users", "/profile", MergeTypeReplace, `{invalid`)

	list := c.List(ctx, "users")
	if list.Err != nil {
		t.Fatalf("List: %v", list.Err)
	}
	_, err := ReadString(ctx, list)
	if err == nil {
		t.Fatal("read of a poison body must fail, not return a corrupt document")
	}
	// The error must carry what an operator needs to locate the delta.
	for _, want := range []string{list.Entries[0].TsSeq.String(), h.URI} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should identify the offending delta (%s): %v", want, err)
		}
	}

	// The failed read must not have snapshotted anything.
	if snap, _ := liveSnap(ctx, c, "users"); snap != nil {
		t.Fatalf("a failed read must not persist a snapshot, got %+v", snap)
	}

	// Recovery: RemoveDelta with the tsSeq the merge error names clears the
	// poison entry, and the catalog reads again.
	removed, err := c.RemoveDelta(ctx, "users", list.Entries[0].TsSeq.String())
	if err != nil {
		t.Fatalf("RemoveDelta: %v", err)
	}
	if !removed {
		t.Fatal("RemoveDelta reported nothing removed")
	}
	got, err := ReadString(ctx, c.List(ctx, "users"))
	if err != nil {
		t.Fatalf("read after RemoveDelta: %v", err)
	}
	if got != "{}" {
		t.Fatalf("read after RemoveDelta = %q, want empty document", got)
	}
}

type panickingStore struct{ storage.Storage }

func (panickingStore) GetWithMeta(context.Context, string) ([]byte, map[string]string, error) {
	panic("backend boom")
}

// TestReadStoragePanicIsReturned: bodies are fetched on goroutines the
// read started, where the caller's recover cannot reach them. A panic in a
// storage backend must come back as the read's error, not end the process.
func TestReadStoragePanicIsReturned(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"a":1}`)
	c.resolve = func(storage.Kind, string, string) (storage.Storage, error) { return panickingStore{}, nil }

	_, err := ReadString(ctx, c.List(ctx, "users"))
	if err == nil || !strings.Contains(err.Error(), "storage panicked") || !strings.Contains(err.Error(), "backend boom") {
		t.Fatalf("read = %v, want the backend's panic as an error", err)
	}
}

// TestAnObjectWithoutItsMetadataFailsLoudly: where a write goes and
// how it merges is in the metadata of its object and nowhere else. An object
// that does not carry it — put there some other way than through the
// presigned URL, or copied by a tool that dropped it — must fail the read
// with the delta named. It is never merged at a guessed place: a body with a
// merge type and no path would otherwise replace the whole document.
func TestAnObjectWithoutItsMetadataFailsLoudly(t *testing.T) {
	for name, meta := range map[string]map[string]string{
		"no metadata":        nil,
		"no path":            {metaMergeType: "1"},
		"no merge type":      {metaPath: "/profile"},
		"unknown merge type": {metaPath: "/profile", metaMergeType: "3"},
		"a path that is not": {metaPath: "profile", metaMergeType: "1"},
	} {
		t.Run(name, func(t *testing.T) {
			c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
			writeDelta(t, c, store, "users", "/keep", MergeTypeReplace, `1`)
			h, err := beginWrite(c, WriteRequest{Catalog: "users", Path: "/profile", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data"})
			if err != nil {
				t.Fatal(err)
			}
			h.Upload.Headers = meta // the upload that did not send what was signed
			if err := upload(store, h, `{"wiped":true}`); err != nil {
				t.Fatal(err)
			}
			if err := c.WriteNotify(ctx, h); err != nil {
				t.Fatal(err)
			}

			list := c.List(ctx, "users")
			bad := list.Entries[len(list.Entries)-1].TsSeq.String()
			_, err = ReadString(ctx, list)
			if err == nil || !strings.Contains(err.Error(), "metadata") {
				t.Fatalf("read = %v; want it to fail on the object's metadata", err)
			}
			for _, want := range []string{bad, h.URI, "RemoveDelta"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the error should name %q: %v", want, err)
				}
			}
			if snap, _ := liveSnap(ctx, c, "users"); snap != nil {
				t.Fatalf("a failed read must not persist a snapshot, got %+v", snap)
			}

			if removed, err := c.RemoveDelta(ctx, "users", bad); err != nil || !removed {
				t.Fatalf("RemoveDelta = %v, %v", removed, err)
			}
			if got, err := ReadString(ctx, c.List(ctx, "users")); err != nil || got != `{"keep":1}` {
				t.Fatalf("read after RemoveDelta = %q, %v; want the writes before it", got, err)
			}
		})
	}
}

// TestRead_ABodyNestedTooDeepForItsPathFailsTheRead: a body nested as deep
// as encoding/json reads is valid on its own, and one key above it makes the
// document one level too deep. Such a write fails the read like any body
// that cannot be used: every Read* returns the error, which names the write,
// no snapshot is saved from it, and RemoveDelta brings the catalog back.
// Merged and snapshotted instead, it would have failed every decoding read
// from then on, with nothing left to remove.
func TestRead_ABodyNestedTooDeepForItsPathFailsTheRead(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	writeDelta(t, c, store, "doc", "/", MergeTypeReplace, `{"ok":1}`)
	deep := writeDelta(t, c, store, "doc", "/a", MergeTypeReplace, strings.Repeat("[", 10000)+"0"+strings.Repeat("]", 10000))

	for name, read := range map[string]func(*ListResult) error{
		"ReadBytes":  func(l *ListResult) error { _, err := ReadBytes(ctx, l); return err },
		"ReadString": func(l *ListResult) error { _, err := ReadString(ctx, l); return err },
		"ReadMap":    func(l *ListResult) error { _, err := ReadMap(ctx, l); return err },
	} {
		err := read(c.List(ctx, "doc"))
		if err == nil || !strings.Contains(err.Error(), "nested too deep") || !strings.Contains(err.Error(), deep.URI) {
			t.Errorf("%s: %v; want an error that says the body is nested too deep and names %s", name, err, deep.URI)
		}
	}
	if snap, err := liveSnap(ctx, c, "doc"); err != nil || snap != nil {
		t.Fatalf("a snapshot was saved from a document that cannot be read: %+v, %v", snap, err)
	}

	list := c.List(ctx, "doc")
	if len(list.Entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(list.Entries))
	}
	if removed, err := c.RemoveDelta(ctx, "doc", list.Entries[1].TsSeq.String()); err != nil || !removed {
		t.Fatalf("RemoveDelta: %v, %v", removed, err)
	}
	if got, err := ReadString(ctx, c.List(ctx, "doc")); err != nil || got != `{"ok":1}` {
		t.Fatalf("after the removal: %s, %v", got, err)
	}
}

// TestRead_AnEmptySnapshotIsAnError: an empty object is no document, and Lake
// never saves one. Read as if it were nothing, the catalog would be whatever
// was written after it — and that would be saved as the next snapshot, with
// all the lost one held gone for good. The read fails instead, with or
// without writes after the snapshot, and nothing is saved.
func TestRead_AnEmptySnapshotIsAnError(t *testing.T) {
	for name, emptied := range map[string]string{"no bytes at all": "", "only white space": " \n"} {
		t.Run(name, func(t *testing.T) {
			c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
			writeDelta(t, c, store, "doc", "/", MergeTypeReplace, `{"history":"all of it"}`)
			if _, err := ReadString(ctx, c.List(ctx, "doc")); err != nil {
				t.Fatal(err)
			}
			if !waitFor(func() bool { snap, _ := liveSnap(ctx, c, "doc"); return snap != nil }) {
				t.Fatal("no snapshot was saved")
			}
			snap, _ := liveSnap(ctx, c, "doc")
			_, _, path, err := objkey.ParseURI(snap.URI)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Bucket("snaps").Put(ctx, path, []byte(emptied)); err != nil {
				t.Fatal(err)
			}

			if got, err := ReadString(ctx, c.List(ctx, "doc")); err == nil || !strings.Contains(err.Error(), "is empty") {
				t.Fatalf("with nothing after the snapshot: %q, %v; want an error", got, err)
			}
			writeDelta(t, c, store, "doc", "/a", MergeTypeRFC7396, `{"b":1}`)
			if got, err := ReadString(ctx, c.List(ctx, "doc")); err == nil || !strings.Contains(err.Error(), "is empty") {
				t.Fatalf("with a write after the snapshot: %q, %v; want an error", got, err)
			}
			time.Sleep(50 * time.Millisecond) // a snapshot of the wrong document would be saved by now
			if now, _ := liveSnap(ctx, c, "doc"); now == nil || now.URI != snap.URI {
				t.Fatalf("the live snapshot changed: %+v", now)
			}
		})
	}
}

// stalling is a bucket whose fetches, once on is set, wait for their context
// to end, as a backend that does not answer.
type stalling struct {
	presignBucket
	on *atomic.Bool
}

func (s stalling) wait(ctx context.Context) error {
	if !s.on.Load() {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

func (s stalling) Get(ctx context.Context, path string) ([]byte, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return s.presignBucket.Get(ctx, path)
}

func (s stalling) GetWithMeta(ctx context.Context, path string) ([]byte, map[string]string, error) {
	if err := s.wait(ctx); err != nil {
		return nil, nil, err
	}
	return s.presignBucket.GetWithMeta(ctx, path)
}

// TestRead_TheFirstFailureEndsTheRead: a read fetches its snapshot and its
// deltas at once, and the first fetch to fail ends it. The others are
// cancelled, not waited for, and the error is that first failure's. So a
// delta that cannot be used is reported as such, with the entry to remove,
// even while the snapshot does not come: behind the snapshot's timeout
// nobody would find it. And a snapshot that cannot be had is reported at
// once, not after every delta has been fetched for nothing.
func TestRead_TheFirstFailureEndsTheRead(t *testing.T) {
	// A catalog with a snapshot, and backends that can be made to stall.
	setup := func(t *testing.T) (c *Client, store *mem.Store, snaps, deltas *atomic.Bool) {
		rdb, prefix := redisTestDB(t, 13), testPrefix(t)
		cleanupKeys(t, rdb, prefix+":*")
		store, snaps, deltas = mem.New(), new(atomic.Bool), new(atomic.Bool)
		c = testClient(prefix, rdb, func(kind storage.Kind, _, bucket string) (storage.Storage, error) {
			if kind == storage.Snap {
				return stalling{presignBucket{store.Bucket(bucket)}, snaps}, nil
			}
			return stalling{presignBucket{store.Bucket(bucket)}, deltas}, nil
		}, WithSnapTarget("mem", "snaps"))
		ctx := context.Background()
		writeDelta(t, c, store, "doc", "/", MergeTypeReplace, `{"a":1}`)
		if _, err := ReadString(ctx, c.List(ctx, "doc")); err != nil {
			t.Fatal(err)
		}
		if !waitFor(func() bool { snap, _ := liveSnap(ctx, c, "doc"); return snap != nil }) {
			t.Fatal("no snapshot was saved")
		}
		return c, store, snaps, deltas
	}
	// read is one read that gives up after two seconds, and how long it took.
	read := func(c *Client) (time.Duration, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		start := time.Now()
		_, err := ReadString(ctx, c.List(ctx, "doc"))
		return time.Since(start), err
	}

	t.Run("a delta that cannot be used, and a snapshot that does not come", func(t *testing.T) {
		c, store, snaps, _ := setup(t)
		bad := writeDelta(t, c, store, "doc", "/b", MergeTypeReplace, ``)
		snaps.Store(true)
		took, err := read(c)
		if err == nil || !strings.Contains(err.Error(), "is empty") || !strings.Contains(err.Error(), bad.URI) || !strings.Contains(err.Error(), "RemoveDelta") {
			t.Errorf("the read = %v; want the error of the delta at %s, which says how to remove it", err, bad.URI)
		}
		if took > time.Second {
			t.Errorf("the read took %v: it waited for the snapshot after the delta had failed", took)
		}
	})
	t.Run("a snapshot that is gone, and deltas that do not come", func(t *testing.T) {
		c, store, _, deltas := setup(t)
		writeDelta(t, c, store, "doc", "/b", MergeTypeReplace, `2`)
		snap, _ := liveSnap(context.Background(), c, "doc")
		_, _, path, err := objkey.ParseURI(snap.URI)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Bucket("snaps").Delete(context.Background(), path); err != nil {
			t.Fatal(err)
		}
		deltas.Store(true)
		took, err := read(c)
		if err == nil || !strings.Contains(err.Error(), "load snapshot") || errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("the read = %v; want the error of the snapshot", err)
		}
		if took > time.Second {
			t.Errorf("the read took %v: it waited for the deltas after the snapshot had failed", took)
		}
	})
}
