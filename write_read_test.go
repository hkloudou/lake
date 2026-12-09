package lake

import (
	"strings"
	"testing"

	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/tidwall/gjson"
)

// TestWriteReadRoundTrip_Redis exercises the full new-model flow against a real
// Redis: NewWriteHandle (presign) → direct upload → WriteNotify (URI in the delta)
// → List → Read (resolve URI → fetch → merge). Skips when Redis is unreachable.
func TestWriteReadRoundTrip_Redis(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	write := func(path string, mt MergeType, body string) {
		t.Helper()
		if h := writeDelta(t, c, store, "users", path, mt, body); !strings.HasPrefix(h.URI, "mem://data/users/") {
			t.Fatalf("handle URI = %q, want it under mem://data/users/", h.URI)
		}
	}

	write("/", MergeTypeReplace, `{"name":"Alice","age":30}`)
	write("/profile", MergeTypeRFC7396, `{"city":"NYC","age":31}`)

	list := c.List(ctx, "users")
	if list.Err != nil {
		t.Fatalf("List: %v", list.Err)
	}
	got, err := ReadString(ctx, list)
	if err != nil {
		t.Fatalf("ReadString: %v", err)
	}
	r := gjson.Parse(got)
	if r.Get("name").String() != "Alice" {
		t.Errorf("name = %q, want Alice (doc: %s)", r.Get("name").String(), got)
	}
	if r.Get("age").Int() != 30 {
		t.Errorf("age = %d, want 30 (doc: %s)", r.Get("age").Int(), got)
	}
	if r.Get("profile.city").String() != "NYC" || r.Get("profile.age").Int() != 31 {
		t.Errorf("profile = %s, want {city:NYC,age:31}", r.Get("profile").Raw)
	}

	// ReadString triggered an async snapshot save (WithSnapTarget). Wait for it to
	// be indexed, both to exercise that path and so its "<prefix>:s" write lands
	// before cleanup (a fire-and-forget goroutine otherwise writes after Cleanup).
	if !waitFor(func() bool { s, _ := c.idx.GetLatestSnap(ctx, "users"); return s != nil }) {
		t.Fatal("snapshot was not indexed within timeout")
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
	if !waitFor(func() bool { snap, _ = c.idx.GetLatestSnap(ctx, "users"); return snap != nil }) {
		t.Fatal("snapshot was not indexed within timeout")
	}
	_, _, path, err := objkey.ParseURI(snap.URI)
	if err != nil {
		t.Fatalf("parse snap URI %q: %v", snap.URI, err)
	}
	data, err := store.Bucket("snaps").Get(ctx, "users", path)
	if err != nil {
		t.Fatalf("fetch snap object: %v", err)
	}
	if string(data) != doc {
		t.Fatalf("snapshot content corrupted by caller mutation: got %q, want %q", data, doc)
	}
}
