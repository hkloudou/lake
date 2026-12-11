package lake

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/hkloudou/lake/v3/storage"
	"github.com/hkloudou/lake/v3/storage/file"
	"github.com/hkloudou/lake/v3/storage/mem"
)

// TestSaveSnapshot_EmitsSnapshotErrorEvent: the snapshot save runs
// fire-and-forget off the read path, so its error never reaches a caller —
// the SnapshotError event is the only way an operator can notice a snap
// target that never works (bad credentials, missing bucket, down store).
func TestSaveSnapshot_EmitsSnapshotErrorEvent(t *testing.T) {
	resolve := func(_ storage.Kind, _, _ string) (storage.Storage, error) {
		return nil, errIntentional // every resolution fails, incl. the snap target
	}
	c := newDeadClientOpts(t, resolve, WithSnapTarget("mem", "snaps"))
	spy := &spyHandler{}
	c.Use(spy.handler())

	_, err := c.saveSnapshot(context.Background(), "users", "",
		TimeSeqID{Timestamp: 1700000000, SeqID: 1}, []byte("{}"))
	if err == nil {
		t.Fatal("expected saveSnapshot error, got nil")
	}
	if !spy.seen("SnapshotError") {
		t.Fatal("SnapshotError event must be emitted when the snapshot save fails")
	}
}

// TestSaveSnapshotAsync_PanicIsContainedAndObservable: a snap backend that
// PANICS (rather than returning an error) unwinds past saveSnapshot's
// error-emit (named err is nil during unwinding). The guarded wrapper must
// both contain the panic — it runs on a goroutine nothing can recover — and
// still emit SnapshotError, or a panicking snap target would fail forever
// with zero signal.
func TestSaveSnapshotAsync_PanicIsContainedAndObservable(t *testing.T) {
	resolve := func(_ storage.Kind, _, _ string) (storage.Storage, error) {
		panic("resolver boom")
	}
	c := newDeadClientOpts(t, resolve, WithSnapTarget("mem", "snaps"))
	spy := &spyHandler{}
	c.Use(spy.handler())

	// Must not panic the caller (stands in for the detached goroutine).
	c.saveSnapshotAsync("users", "", TimeSeqID{Timestamp: 1700000000, SeqID: 1}, []byte("{}"))

	if !spy.seen("SnapshotError") {
		t.Fatal("SnapshotError event must be emitted when the snapshot save panics")
	}
}

// TestSaveSnapshotAsync_SurvivesAHandlerThatPanics: a handler that panics
// on SnapshotError panics twice here — once on the event for the failed save,
// and again on the event that reports that first panic. Neither may leave the
// detached goroutine.
func TestSaveSnapshotAsync_SurvivesAHandlerThatPanics(t *testing.T) {
	resolve := func(_ storage.Kind, _, _ string) (storage.Storage, error) {
		return nil, errors.New("no such bucket")
	}
	c := newDeadClientOpts(t, resolve, WithSnapTarget("mem", "snaps"))
	calls := 0
	c.Use(func(_, event string, attrs map[string]any) {
		if event == "SnapshotError" {
			calls++
			_ = attrs["err"].(error) // the attribute is a string: this panics
		}
	})

	c.saveSnapshotAsync("users", "", TimeSeqID{Timestamp: 1700000000, SeqID: 1}, []byte("{}"))

	if calls != 2 {
		t.Fatalf("handler saw %d SnapshotError events, want 2", calls)
	}
}

type countingStore struct {
	storage.Storage
	puts *atomic.Int32
}

func (s countingStore) Put(ctx context.Context, path string, data []byte) error {
	s.puts.Add(1)
	return s.Storage.Put(ctx, path, data)
}

// TestWithSnapMinDeltas: with a threshold of 3, reads that see 1 or 2
// deltas past the snap upload nothing; the read that sees 3 snapshots.
func TestWithSnapMinDeltas(t *testing.T) {
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")

	store := mem.New()
	var snapPuts atomic.Int32
	resolve := func(kind storage.Kind, _, bucket string) (storage.Storage, error) {
		if kind == storage.Snap {
			return countingStore{store.Bucket(bucket), &snapPuts}, nil
		}
		return presignBucket{store.Bucket(bucket)}, nil
	}
	c := testClient(prefix, rdb, resolve, WithSnapTarget("mem", "snaps"), WithSnapMinDeltas(3))
	ctx := context.Background()

	writeAndRead := func() {
		t.Helper()
		writeDelta(t, c, store, "doc", "/n", MergeTypeReplace, `1`)
		if _, err := ReadString(ctx, c.List(ctx, "doc")); err != nil {
			t.Fatal(err)
		}
	}

	writeAndRead()
	writeAndRead()
	if waitFor(func() bool { return snapPuts.Load() > 0 }) {
		t.Fatalf("snapshot uploaded below the threshold (%d puts)", snapPuts.Load())
	}
	writeAndRead()
	if !waitFor(func() bool { s, _ := liveSnap(ctx, c, "doc"); return s != nil }) {
		t.Fatal("third delta must trigger a snapshot")
	}
	if snapPuts.Load() != 1 {
		t.Fatalf("snapshot uploads = %d, want 1", snapPuts.Load())
	}
}

// TestSnapshotOnFileBackend: deltas in an object store, snapshots in a
// directory tree — the split a filesystem snap target implies, since it
// cannot presign an upload. The recorded URI names the bucket and the path
// only, so a second process whose tree is mounted somewhere else reads the
// same snapshot.
func TestSnapshotOnFileBackend(t *testing.T) {
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store, root, ctx := mem.New(), t.TempDir(), context.Background()
	resolver := func(root string) storage.Resolver {
		deltas := presignResolver(store)
		return func(kind storage.Kind, provider, bucket string) (storage.Storage, error) {
			if provider == "file" {
				return file.New(root).Bucket(bucket), nil
			}
			return deltas(kind, provider, bucket)
		}
	}
	c := testClient(prefix, rdb, resolver(root), WithSnapTarget("file", "snaps"))

	// A dot-led segment is an ordinary folder on disk.
	const catalog, doc = "acme/.common/orders", `{"total":7}`
	h := writeDelta(t, c, store, catalog, "/total", MergeTypeReplace, `7`)
	if got, err := ReadString(ctx, c.List(ctx, catalog)); err != nil || got != doc {
		t.Fatalf("first read = %q, %v", got, err)
	}

	var snap *SnapInfo
	if !waitFor(func() bool { snap, _ = liveSnap(ctx, c, catalog); return snap != nil }) {
		t.Fatal("snapshot was not indexed within timeout")
	}
	stop := c.List(ctx, catalog).LatestSnap.StopTsSeq.String()
	if want := "file://snaps/" + catalog + "/" + stop + ".snap"; snap.URI != want {
		t.Fatalf("snap URI = %q, want %q", snap.URI, want)
	}
	onDisk := filepath.Join(root, "snaps", "acme", ".common", "orders", stop+".snap")
	if data, err := os.ReadFile(onDisk); err != nil || string(data) != doc {
		t.Fatalf("snapshot file = %q, %v", data, err)
	}

	// Another process: the same tree, mounted at another place. The delta the
	// snapshot absorbed is emptied, so the document can only come from the file.
	elsewhere := filepath.Join(t.TempDir(), "mnt")
	if err := os.Rename(root, elsewhere); err != nil {
		t.Fatal(err)
	}
	if err := upload(store, h, ""); err != nil {
		t.Fatal(err)
	}
	other := testClient(prefix, rdb, resolver(elsewhere), WithSnapTarget("file", "snaps"))
	list := other.List(ctx, catalog)
	if list.Err != nil || len(list.Entries) != 0 {
		t.Fatalf("list after the snapshot = %d deltas, %v; want none", len(list.Entries), list.Err)
	}
	if got, err := ReadString(ctx, list); err != nil || got != doc {
		t.Fatalf("read from the snapshot = %q, %v", got, err)
	}
}
