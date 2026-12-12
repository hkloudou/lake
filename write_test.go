package lake

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/storage"
)

// TestWriteReadRoundTrip exercises the full new-model flow against a real
// Redis: NewWriteHandle (presign) → direct upload → WriteNotify (URI in the delta)
// → List → Read (resolve URI → fetch → merge). Skips when Redis is unreachable.
func TestWriteReadRoundTrip(t *testing.T) {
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
	if want := `{"name":"Alice","age":30,"profile":{"city":"NYC","age":31}}`; got != want {
		t.Errorf("doc = %s, want %s", got, want)
	}

	// ReadString triggered an async snapshot save (WithSnapTarget). Wait for it to
	// be indexed, both to exercise that path and so its "<prefix>:s" write lands
	// before cleanup (a fire-and-forget goroutine otherwise writes after Cleanup).
	if !waitFor(func() bool { s, _ := liveSnap(ctx, c, "users"); return s != nil }) {
		t.Fatal("snapshot was not indexed within timeout")
	}
}

// TestNewWriteHandle_RejectsInvalidMergeType: the merge type is signed into
// the upload and read back from the object, so the one place it is checked
// is where the handle is minted — before anything is resolved or signed.
// TestWrite_SlashIsTheOnlySeparatorOfAPath goes the whole way — handle,
// upload, notify, read — with paths that differ only in "." against "/":
// "/a.b" is the member named "a.b" and "/a/b" is the member "b" of "a", and
// each write lands in its own place. A segment that starts with a digit is
// refused when the handle is asked for: a path never addresses an element of
// an array, and "/items/0" would read as if it did.
func TestWrite_SlashIsTheOnlySeparatorOfAPath(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "doc", "/", MergeTypeReplace, `{"items":[7,8]}`)
	writeDelta(t, c, store, "doc", "/a/b", MergeTypeReplace, `1`)
	writeDelta(t, c, store, "doc", "/a.b", MergeTypeReplace, `2`)
	writeDelta(t, c, store, "doc", "/a-b", MergeTypeRFC7396, `{"v1.2":3}`)
	writeDelta(t, c, store, "doc", "/a.b", MergeTypeRFC7396, `{"x":4}`)

	got, err := ReadString(ctx, c.List(ctx, "doc"))
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"items":[7,8],"a":{"b":1},"a.b":{"x":4},"a-b":{"v1.2":3}}`; got != want {
		t.Fatalf("doc = %s, want %s", got, want)
	}

	for _, path := range []string{"/items/0", "/0", "/1.2", "/a/-b", "/.a", "/a~b", "/a b"} {
		if _, err := beginWrite(c, WriteRequest{Catalog: "doc", Path: path, MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data"}); err == nil {
			t.Errorf("a handle was issued for the path %q", path)
		}
	}
}

func TestNewWriteHandle_RejectsInvalidMergeType(t *testing.T) {
	for _, mt := range []MergeType{0, 3, -1} { // 0 is a request that set no type
		_, err := NewWriteHandle(context.Background(), WriteRequest{
			Catalog: "users", Path: "/", MergeType: mt, Provider: "mem", Bucket: "data",
		}, failingResolver)
		if err == nil || !strings.Contains(err.Error(), "invalid mergeType") {
			t.Fatalf("mergeType %d: expected invalid mergeType error, got %v", mt, err)
		}
	}
}

// testUUID is a well-formed (32 lowercase hex) UUID segment for delta paths
// that must pass the URI binding check and reach a later validation step.
const testUUID = "0123456789abcdef0123456789abcdef"

func TestWriteNotify_RejectsMalformedURIBeforeRedis(t *testing.T) {
	c := newDeadClient(t)
	err := c.WriteNotify(context.Background(), &WriteHandle{
		Catalog: "users",
		URI:     "oops",
	})
	if err == nil {
		t.Fatal("expected invalid storage URI error, got nil")
	}
	if !strings.Contains(err.Error(), "invalid storage URI") {
		t.Fatalf("expected invalid storage URI error, got %v", err)
	}
}

// TestWriteNotify_RejectsForeignURI: handles round-trip through untrusted
// clients, so Notify must refuse a URI whose object path is not a delta path
// of this handle's own catalog — another catalog's object, a free-form path,
// a snapshot, or a delta path whose UUID segment is malformed (the segment
// is the only free text in the path, so it must be exactly 32 lowercase hex).
func TestWriteNotify_RejectsForeignURI(t *testing.T) {
	c := newDeadClient(t)
	for _, uri := range []string{
		"mem://data/" + objkey.DeltaPath("other-catalog", testUUID), // another catalog's object
		"mem://data/arbitrary/object.dat",                           // free-form path
		"mem://data/" + objkey.SnapPath("users", "1700000000_1"),    // a snap, not a delta
		"mem://data/" + objkey.DeltaPath("users", "short"),
		"mem://data/" + objkey.DeltaPath("users", strings.Repeat("g", 32)),
		"mem://data/" + objkey.DeltaPath("users", testUUID+"ff"),
		"mem://data/" + objkey.DeltaPath("users", "../"+testUUID[3:]),
	} {
		err := c.WriteNotify(context.Background(), &WriteHandle{
			Catalog: "users",
			URI:     uri,
		})
		if err == nil || !strings.Contains(err.Error(), "is not a delta object") {
			t.Fatalf("uri %q: expected not-a-delta error, got %v", uri, err)
		}
	}
	// The exact shape NewWriteHandle mints passes this check (and then fails
	// only on the unreachable Redis).
	err := c.WriteNotify(context.Background(), &WriteHandle{
		Catalog: "users",
		URI:     "mem://data/" + objkey.DeltaPath("users", testUUID),
	})
	if err == nil || strings.Contains(err.Error(), "is not a delta object") {
		t.Fatalf("well-formed delta URI must pass the binding check, got %v", err)
	}
}

// TestNewWriteHandle_RejectsAmbiguousProviderBucket: provider and bucket are
// embedded in the delta URI "provider://bucket/path", which ParseURI splits
// on the first "://" and the first "/" — a "/" or ":" inside either part
// would make the recorded locator resolve to a different object than the one
// presigned. NewWriteHandle must reject such names before presigning anything.
func TestNewWriteHandle_RejectsAmbiguousProviderBucket(t *testing.T) {
	for _, tc := range []struct{ provider, bucket string }{
		{"oss/x", "data"},   // "/" in provider
		{"oss:x", "data"},   // ":" in provider (would nest into "://")
		{"oss", "data/sub"}, // "/" in bucket → ParseURI eats it as path
		{"oss", "data:1"},   // ":" in bucket
		{"oss", "da|ta"},    // outside the charset
		{".oss", "data"},    // leading dot
		{"oss", "-data"},    // leading dash
	} {
		_, err := NewWriteHandle(context.Background(), WriteRequest{
			Catalog: "users", Path: "/", MergeType: MergeTypeReplace,
			Provider: tc.provider, Bucket: tc.bucket,
		}, failingResolver)
		if err == nil || !strings.Contains(err.Error(), "invalid storage") {
			t.Fatalf("provider=%q bucket=%q: expected invalid storage error, got %v", tc.provider, tc.bucket, err)
		}
	}
}

// TestWriteNotify_RejectsAmbiguousURIParts: the handle URI is untrusted
// input recorded verbatim into the index, where reads feed its parsed
// provider/bucket to the resolver — so notify holds both to NewWriteHandle's
// charset even when the path component binds correctly.
func TestWriteNotify_RejectsAmbiguousURIParts(t *testing.T) {
	c := newDeadClient(t)
	for _, uri := range []string{
		"me:m://data/" + objkey.DeltaPath("users", testUUID), // ":" in provider
		"mem://da|ta/" + objkey.DeltaPath("users", testUUID), // "|" in bucket
	} {
		err := c.WriteNotify(context.Background(), &WriteHandle{
			Catalog: "users",
			URI:     uri,
		})
		if err == nil || !strings.Contains(err.Error(), "invalid storage") {
			t.Fatalf("uri %q: expected invalid storage error, got %v", uri, err)
		}
	}
}

func TestNewWriteHandle_ZeroTTLUsesDefaultTTL(t *testing.T) {
	var got time.Duration
	rec := func(_ storage.Kind, _, _ string) (storage.Storage, error) {
		return ttlRecorder{&got}, nil
	}
	if _, err := NewWriteHandle(context.Background(), WriteRequest{
		Catalog: "users", Path: "/", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data",
	}, rec, WithUploadTTL(0)); err != nil {
		t.Fatalf("NewWriteHandle: %v", err)
	}
	if got != 15*time.Minute {
		t.Fatalf("presign TTL = %v, want the 15m default", got)
	}
}

// ttlRecorder is a presign-capable Storage that records the TTL it is asked for.
type ttlRecorder struct{ ttl *time.Duration }

func (ttlRecorder) Get(context.Context, string) ([]byte, error) { return nil, nil }
func (ttlRecorder) Put(context.Context, string, []byte) error   { return nil }
func (ttlRecorder) GetWithMeta(context.Context, string) ([]byte, map[string]string, error) {
	return nil, nil, nil
}
func (r ttlRecorder) PresignPut(_ context.Context, _ string, o storage.PresignOptions) (storage.PresignedUpload, error) {
	*r.ttl = o.TTL
	return storage.PresignedUpload{URL: "x://upload", Method: "PUT"}, nil
}

// TestNewWriteHandle_SignsWhatTheWriteDoes: the field path and the merge
// type go into the upload's signed metadata, and nowhere else: the handle
// carries the catalog and the object's URI only, so nobody who holds it can
// change what the write does.
func TestNewWriteHandle_SignsWhatTheWriteDoes(t *testing.T) {
	var signed map[string]string
	h, err := NewWriteHandle(context.Background(), WriteRequest{
		Catalog: "users", Path: "/profile/name", MergeType: MergeTypeRFC7396, Provider: "mem", Bucket: "data",
	}, func(storage.Kind, string, string) (storage.Storage, error) { return metaRecorder{&signed}, nil })
	if err != nil {
		t.Fatal(err)
	}
	if len(signed) != 2 || signed["path"] != "/profile/name" || signed["merge-type"] != "2" {
		t.Fatalf("signed metadata = %v; want the path and the merge type", signed)
	}
	js, _ := json.Marshal(h)
	if got := string(js); strings.Contains(got, "profile") || strings.Contains(got, "mergeType") {
		t.Fatalf("handle = %s; the path and the merge type must not travel in it", got)
	}
	if !strings.HasPrefix(h.URI, "mem://data/users/") || h.Catalog != "users" {
		t.Fatalf("handle = %+v", h)
	}
}

type metaRecorder struct{ signed *map[string]string }

func (metaRecorder) Get(context.Context, string) ([]byte, error) { return nil, nil }
func (metaRecorder) Put(context.Context, string, []byte) error   { return nil }
func (metaRecorder) GetWithMeta(context.Context, string) ([]byte, map[string]string, error) {
	return nil, nil, nil
}
func (r metaRecorder) PresignPut(_ context.Context, _ string, o storage.PresignOptions) (storage.PresignedUpload, error) {
	*r.signed = o.UserMetadata
	return storage.PresignedUpload{URL: "x://upload", Method: "PUT"}, nil
}

// TestNewWriteHandle_NeedsABackendThatReturnsMetadata: a backend that can
// take the upload but cannot give the metadata back would accept writes that
// no read can ever apply. That is refused when the handle is minted.
func TestNewWriteHandle_NeedsABackendThatReturnsMetadata(t *testing.T) {
	_, err := NewWriteHandle(context.Background(), WriteRequest{
		Catalog: "users", Path: "/", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data",
	}, func(storage.Kind, string, string) (storage.Storage, error) { return presignOnly{}, nil })
	if !errors.Is(err, storage.ErrMetaNotSupported) {
		t.Fatalf("NewWriteHandle = %v, want ErrMetaNotSupported", err)
	}
}

type presignOnly struct{}

func (presignOnly) Get(context.Context, string) ([]byte, error) { return nil, nil }
func (presignOnly) Put(context.Context, string, []byte) error   { return nil }
func (presignOnly) PresignPut(context.Context, string, storage.PresignOptions) (storage.PresignedUpload, error) {
	return storage.PresignedUpload{URL: "x://upload", Method: "PUT"}, nil
}

func TestNewWriteHandle_NilResolverIsAnError(t *testing.T) {
	req := WriteRequest{Catalog: "users", Path: "/", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data"}
	if _, err := NewWriteHandle(context.Background(), req, nil); err == nil {
		t.Fatal("nil resolver must be an error, not a panic")
	}
}

// TestNewWriteHandle_RequiresPresigner: a backend without presign capability
// (the memory backend) cannot start a write.
func TestNewWriteHandle_RequiresPresigner(t *testing.T) {
	req := WriteRequest{Catalog: "users", Path: "/", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data"}
	if _, err := NewWriteHandle(context.Background(), req, memResolver()); err != ErrPresignNotSupported {
		t.Fatalf("err = %v, want ErrPresignNotSupported", err)
	}
}

func TestCatalogValidation_NewWriteHandle(t *testing.T) {
	_, err := NewWriteHandle(context.Background(), WriteRequest{
		Catalog:   "/leading-slash",
		Path:      "/x",
		MergeType: MergeTypeReplace,
	}, failingResolver)
	if !isValidationErr(err) {
		t.Fatalf("expected catalog validation error, got %v", err)
	}
}

func TestCatalogValidation_AcceptsHierarchy(t *testing.T) {
	// Internal "/" is allowed. The call fails later (missing Provider/Bucket)
	// but NOT at catalog validation.
	_, err := NewWriteHandle(context.Background(), WriteRequest{
		Catalog:   "tenantA/users",
		Path:      "/x",
		MergeType: MergeTypeReplace,
	}, failingResolver)
	if isValidationErr(err) {
		t.Fatalf("internal / should be allowed; got validation error: %v", err)
	}
	if err == nil {
		t.Fatal("expected non-validation error (missing provider), got nil")
	}
}

// TestWriteNotify_IdempotentRetry pins the retry contract: a handle
// whose Notify succeeded but whose response was lost is retried by the
// client, possibly after other writes landed. The retry must return success
// WITHOUT appending a second delta — otherwise the retried body gets a newer
// tsSeq than the writes in between and silently overwrites them. That holds
// while the write is in the log, snapshotted or not. Once an operator has
// removed it, the handle commits again, as a new write.
func TestWriteNotify_IdempotentRetry(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))

	begin := func(body string) *WriteHandle {
		t.Helper()
		h, err := beginWrite(c, WriteRequest{
			Catalog: "acct", Path: "/x", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data",
		})
		if err != nil {
			t.Fatalf("NewWriteHandle: %v", err)
		}
		if err := upload(store, h, body); err != nil {
			t.Fatalf("upload: %v", err)
		}
		return h
	}

	hA := begin(`1`)
	if err := c.WriteNotify(ctx, hA); err != nil {
		t.Fatalf("Notify A: %v", err)
	}
	hB := begin(`2`)
	if err := c.WriteNotify(ctx, hB); err != nil {
		t.Fatalf("Notify B: %v", err)
	}
	// The client never saw A's response and retries it after B landed.
	if err := c.WriteNotify(ctx, hA); err != nil {
		t.Fatalf("retried Notify A must succeed: %v", err)
	}

	list := c.List(ctx, "acct")
	if list.Err != nil {
		t.Fatal(list.Err)
	}
	if len(list.Entries) != 2 {
		t.Fatalf("entries = %d, want 2 (the retry must not append)", len(list.Entries))
	}
	got, err := ReadString(ctx, list)
	if err != nil {
		t.Fatal(err)
	}
	if got != `{"x":2}` {
		t.Fatalf("doc = %s, want /x=2 (B must not be overwritten by A's retry)", got)
	}

	// A read snapshots the catalog; the entries stay in the log, and a retry
	// that comes after is still the same write.
	if _, err := c.saveSnapshot(ctx, "acct", "", list.Entries[1].TsSeq, []byte(got)); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteNotify(ctx, hA); err != nil {
		t.Fatalf("retried Notify A after a snapshot: %v", err)
	}
	after := c.List(ctx, "acct")
	if after.Err != nil || after.LatestSnap == nil || len(after.Entries) != 0 {
		t.Fatalf("after the snapshot and a retry: %+v; want nothing past the snapshot", after)
	}

	// A write the operator removed is no longer in the log: its handle
	// commits it again, and it is then the newest write.
	if removed, err := c.RemoveDelta(ctx, "acct", list.Entries[0].TsSeq.String()); err != nil || !removed {
		t.Fatalf("RemoveDelta: removed=%v err=%v", removed, err)
	}
	if err := c.WriteNotify(ctx, hA); err != nil {
		t.Fatalf("Notify A after removal: %v", err)
	}
	again := c.List(ctx, "acct")
	if again.Err != nil || len(again.Entries) != 1 || again.Entries[0].URI != hA.URI || again.Entries[0].TsSeq.Score() <= list.Entries[1].TsSeq.Score() {
		t.Fatalf("after the removal and a retry: %+v; want A committed again, after B", again.Entries)
	}
}

// TestNotifyMonotonicAcrossClockRegression pins the allocator floor: a
// Redis clock that steps BACKWARDS (failover to a lagging replica, NTP step)
// must not mint a tsSeq at-or-below anything already issued — duplicates
// would break RemoveDelta targeting and merge order, and a score below the
// snap stop would make an acknowledged write invisible to every read (and
// to any operator trim up to the snapshot).
func TestNotifyMonotonicAcrossClockRegression(t *testing.T) {
	c, store, ctx := newMemClient(t)

	// Simulate "the clock used to be 1h ahead": plant an allocator value in
	// the future, as if issued before a 1-hour backwards step.
	future := time.Now().Unix() + 3600
	if err := redisOf(c).Set(ctx, keyOf(c, ":seq:users"),
		index.TimeSeqID{Timestamp: future, SeqID: 41}.String(), 0).Err(); err != nil {
		t.Fatal(err)
	}

	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":1}`)
	list := c.List(ctx, "users")
	if list.Err != nil || len(list.Entries) != 1 {
		t.Fatalf("List: err=%v entries=%d", list.Err, len(list.Entries))
	}
	got := list.Entries[0].TsSeq
	if got.Timestamp != future || got.SeqID != 42 {
		t.Fatalf("tsSeq = %s, want %d_42 (continuation after the planted floor)", got, future)
	}

	// Stale-allocator floor: a writer that does not maintain the allocator
	// (an older binary in a rolling deploy) may have appended NEWER deltas
	// than the allocator records. The next allocation must still sort after
	// the newest visible delta, never after the stale allocator alone.
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":2}`)
	newest := c.List(ctx, "users").Entries[1].TsSeq
	stale := index.TimeSeqID{Timestamp: newest.Timestamp - 3600, SeqID: 1}
	if err := redisOf(c).Set(ctx, keyOf(c, ":seq:users"), stale.String(), 0).Err(); err != nil {
		t.Fatal(err)
	}
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":3}`)
	list = c.List(ctx, "users")
	if list.Err != nil || len(list.Entries) != 3 {
		t.Fatalf("List after stale allocator: err=%v entries=%d", list.Err, len(list.Entries))
	}
	got3 := list.Entries[2].TsSeq
	if !(got3.Timestamp > newest.Timestamp || (got3.Timestamp == newest.Timestamp && got3.SeqID > newest.SeqID)) {
		t.Fatalf("tsSeq %s does not sort after the newest visible delta %s (stale allocator trusted alone)", got3, newest)
	}

	// Snap-stop floor: even with the allocator key gone (expired), a write
	// must sort strictly after the snapshot bound or it is unreadable.
	stop := index.TimeSeqID{Timestamp: time.Now().Unix() + 7200, SeqID: 7}
	newHistory(t, c, store).snap("users2", -2*time.Hour, 7, `{}`, true)
	writeDelta(t, c, store, "users2", "/", MergeTypeReplace, `{"n":2}`)
	list2 := c.List(ctx, "users2")
	if list2.Err != nil {
		t.Fatal(list2.Err)
	}
	if len(list2.Entries) != 1 {
		t.Fatalf("the write is invisible: %d entries past the snap stop", len(list2.Entries))
	}
	if s := list2.Entries[0].TsSeq; !(s.Timestamp > stop.Timestamp || (s.Timestamp == stop.Timestamp && s.SeqID > stop.SeqID)) {
		t.Fatalf("tsSeq %s does not sort after snap stop %s", s, stop)
	}
}

// TestShard: a write that names a shard has its object stored under the
// shard's prefix, and the snapshot that stops at it is stored there too,
// without the reader being told anything. The catalog is named, read and
// committed to as before; a write without a shard goes where it always did,
// and so does the snapshot that stops at that one.
func TestShard(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	const catalog = "acme/c42/orders"
	write := func(shard, body string) *WriteHandle {
		t.Helper()
		h, err := beginWrite(c, WriteRequest{
			Catalog: catalog, Path: "/", MergeType: MergeTypeRFC7396, Provider: "mem", Bucket: "data", Shard: shard,
		})
		if err != nil {
			t.Fatalf("NewWriteHandle: %v", err)
		}
		if err := upload(store, h, body); err != nil {
			t.Fatal(err)
		}
		if err := c.WriteNotify(ctx, h); err != nil {
			t.Fatalf("WriteNotify: %v", err)
		}
		return h
	}
	// readAndSnapshot reads the catalog and returns the snapshot that read saves.
	readAndSnapshot := func(want string) *SnapInfo {
		t.Helper()
		list := c.List(ctx, catalog)
		if got, err := ReadString(ctx, list); err != nil || got != want {
			t.Fatalf("read = %s, %v; want %s", got, err, want)
		}
		stop := list.Entries[len(list.Entries)-1].TsSeq
		var snap *SnapInfo
		if !waitFor(func() bool { snap, _ = liveSnap(ctx, c, catalog); return snap != nil && snap.StopTsSeq == stop }) {
			t.Fatal("the read's snapshot was not published")
		}
		return snap
	}

	h := write("c42", `{"a":1}`)
	if !strings.HasPrefix(h.URI, "mem://data/e853~/"+catalog+"/") {
		t.Fatalf("URI = %s; want the object under the shard of c42, in front of the catalog", h.URI)
	}
	if snap := readAndSnapshot(`{"a":1}`); !strings.HasPrefix(snap.URI, "mem://snaps/e853~/"+catalog+"/") || !exists(store, snap.URI) {
		t.Fatalf("snapshot = %s; want it under the shard of the write it stops at", snap.URI)
	}

	plain := write("", `{"b":2}`)
	if !strings.HasPrefix(plain.URI, "mem://data/"+catalog+"/") {
		t.Fatalf("URI = %s; want no prefix without a shard", plain.URI)
	}
	if snap := readAndSnapshot(`{"a":1,"b":2}`); !strings.HasPrefix(snap.URI, "mem://snaps/"+catalog+"/") {
		t.Fatalf("snapshot = %s; want no prefix when the write it stops at has none", snap.URI)
	}

	// A shard does not loosen what a handle may name: this catalog's objects.
	stolen := *h
	stolen.Catalog = "acme/c43/orders"
	if err := c.WriteNotify(ctx, &stolen); err == nil || !strings.Contains(err.Error(), "is not a delta object") {
		t.Fatalf("a sharded object of another catalog was committed: %v", err)
	}
}

// TestNewWriteHandle_AResolverThatReturnsNothing: no storage and no error is
// the resolver's mistake, and the error says so instead of saying the
// backend cannot presign.
func TestNewWriteHandle_AResolverThatReturnsNothing(t *testing.T) {
	resolve := func(storage.Kind, string, string) (storage.Storage, error) { return nil, nil }
	_, err := NewWriteHandle(context.Background(), WriteRequest{Catalog: "users", Path: "/", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data"}, resolve)
	if err == nil || errors.Is(err, ErrPresignNotSupported) || !strings.Contains(err.Error(), "nil storage") {
		t.Fatalf("NewWriteHandle = %v, want an error about the nil storage", err)
	}
}
