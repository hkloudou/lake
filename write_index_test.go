package lake

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/storage"
)

// TestWriteNotifyRecordsTheIndexEntry_Redis: the order of writes lives only
// in the index, so each commit is also written next to its body, as
// "{catalog}/{tsSeq}.idx": one line holding the entry exactly as the index
// holds it. That is everything a rebuild of the index would need.
func TestWriteNotifyRecordsTheIndexEntry_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t)
	const catalog = "acme/.common/orders"
	handles := []*WriteHandle{
		writeDelta(t, c, store, catalog, "/total", MergeTypeReplace, `7`),
		writeDelta(t, c, store, catalog, "/", MergeTypeRFC7396, `{"n":1}`),
	}

	list := c.List(ctx, catalog)
	if list.Err != nil || len(list.Entries) != len(handles) {
		t.Fatalf("list = %d entries, %v", len(list.Entries), list.Err)
	}
	for i, h := range handles {
		want := list.Entries[i]
		data, err := store.Bucket("data").Get(ctx, objkey.IndexPath(catalog, want.TsSeq.String()))
		if err != nil {
			t.Fatalf("index entry of %s: %v", want.TsSeq, err)
		}
		line, rest, _ := strings.Cut(string(data), "\n")
		if rest != "" || line != want.Member {
			t.Fatalf("index entry of %s = %q, want the one line %q", want.TsSeq, data, want.Member)
		}
		got, err := index.DecodeDeltaMember(line, want.TsSeq.Score())
		if err != nil {
			t.Fatalf("index entry of %s does not decode: %v", want.TsSeq, err)
		}
		if got.TsSeq != want.TsSeq || got.Path != want.Path || got.MergeType != want.MergeType || got.URI != h.URI {
			t.Errorf("index entry of %s = %+v, want the committed write %+v", want.TsSeq, got, want)
		}
	}
}

type failingPut struct {
	storage.Storage
	fail *atomic.Bool
}

func (s failingPut) Put(ctx context.Context, path string, data []byte) error {
	if s.fail.Load() {
		return errors.New("bucket unavailable")
	}
	return s.Storage.Put(ctx, path, data)
}

// TestWriteNotifyFailsUntilTheIndexEntryIsRecorded_Redis: a nil return means
// committed AND recorded. When the record cannot be written the call fails;
// the retry gets the same entry back and records it, without committing the
// write a second time.
func TestWriteNotifyFailsUntilTheIndexEntryIsRecorded_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t)
	var fail atomic.Bool
	inner := c.resolve
	c.resolve = func(kind storage.Kind, provider, bucket string) (storage.Storage, error) {
		st, err := inner(kind, provider, bucket)
		if kind == storage.Index && err == nil {
			return failingPut{st, &fail}, nil
		}
		return st, err
	}
	h, err := beginWrite(c, WriteRequest{Catalog: "users", Path: "/a", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data"})
	if err != nil {
		t.Fatal(err)
	}
	if err := upload(store, h, `1`); err != nil {
		t.Fatal(err)
	}

	fail.Store(true)
	if err := c.WriteNotify(ctx, h); err == nil || !strings.Contains(err.Error(), "record index entry") {
		t.Fatalf("WriteNotify = %v, want the failed record as an error", err)
	}
	fail.Store(false)
	if err := c.WriteNotify(ctx, h); err != nil {
		t.Fatalf("retry: %v", err)
	}

	list := c.List(ctx, "users")
	if list.Err != nil || len(list.Entries) != 1 {
		t.Fatalf("list = %d entries, %v; the retry must not commit again", len(list.Entries), list.Err)
	}
	if _, err := store.Bucket("data").Get(ctx, objkey.IndexPath("users", list.Entries[0].TsSeq.String())); err != nil {
		t.Fatalf("no index entry after the retry: %v", err)
	}
}
