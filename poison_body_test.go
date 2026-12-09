package lake

import (
	"context"
	"strings"
	"testing"

	"github.com/hkloudou/lake/v3/storage"
)

// TestPoisonBodyFailsLoudly_Redis pins the contract for a body Lake never
// inspects: a client uploads garbage to its presigned location, Notify
// records the delta, and the read must FAIL with the offending delta
// identified — not silently splice the garbage into the merged document and
// then persist that corruption as the catalog's snapshot (which would poison
// every later read).
func TestPoisonBodyFailsLoudly_Redis(t *testing.T) {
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
	if snap, _ := c.idx.GetLatestSnap(ctx, "users"); snap != nil {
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

func (panickingStore) Get(context.Context, string) ([]byte, error) { panic("backend boom") }

// TestReadStoragePanicIsReturned_Redis: bodies are fetched on goroutines the
// read started, where the caller's recover cannot reach them. A panic in a
// storage backend must come back as the read's error, not end the process.
func TestReadStoragePanicIsReturned_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"a":1}`)
	c.resolve = func(storage.Kind, string, string) (storage.Storage, error) { return panickingStore{}, nil }

	_, err := ReadString(ctx, c.List(ctx, "users"))
	if err == nil || !strings.Contains(err.Error(), "storage panicked") || !strings.Contains(err.Error(), "backend boom") {
		t.Fatalf("read = %v, want the backend's panic as an error", err)
	}
}
