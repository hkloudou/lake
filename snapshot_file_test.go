package lake

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/hkloudou/lake/v3/storage"
	"github.com/hkloudou/lake/v3/storage/file"
	"github.com/hkloudou/lake/v3/storage/mem"
)

// TestSnapshotOnFileBackend_Redis: deltas in an object store, snapshots in a
// directory tree — the split a filesystem snap target implies, since it
// cannot presign an upload. The recorded URI names the bucket and the path
// only, so a second process whose tree is mounted somewhere else reads the
// same snapshot.
func TestSnapshotOnFileBackend_Redis(t *testing.T) {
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
	c := newClient(prefix, rdb, resolver(root), WithSnapTarget("file", "snaps"))

	// A dot-led segment is an ordinary folder on disk.
	const catalog, doc = "acme/.common/orders", `{"total":7}`
	h := writeDelta(t, c, store, catalog, "/total", MergeTypeReplace, `7`)
	if got, err := ReadString(ctx, c.List(ctx, catalog)); err != nil || got != doc {
		t.Fatalf("first read = %q, %v", got, err)
	}

	var snap *SnapInfo
	if !waitFor(func() bool { snap, _ = c.idx.GetLatestSnap(ctx, catalog); return snap != nil }) {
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
	other := newClient(prefix, rdb, resolver(elsewhere), WithSnapTarget("file", "snaps"))
	list := other.List(ctx, catalog)
	if list.Err != nil || len(list.Entries) != 0 {
		t.Fatalf("list after the snapshot = %d deltas, %v; want none", len(list.Entries), list.Err)
	}
	if got, err := ReadString(ctx, list); err != nil || got != doc {
		t.Fatalf("read from the snapshot = %q, %v", got, err)
	}
}
