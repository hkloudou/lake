package lake

import (
	"context"
	"strings"
	"testing"

	"github.com/hkloudou/lake/v3/internal/index"
)

// oneCatalog is the names function of a Sampler that reads the catalog its
// key names — the single-document case.
func oneCatalog(key string) []string { return []string{key} }

// TestSampleMemoCodec round-trips the [version, data] format and confirms
// every other shape fails to decode (so a reader treats it as a miss and
// recomputes).
func TestSampleMemoCodec(t *testing.T) {
	version, data, err := unmarshalSample[map[string]int](`["users@1700000000_5#0",{"a":1}]`)
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if version != "users@1700000000_5#0" || data["a"] != 1 {
		t.Fatalf("round-trip: version=%q data=%+v", version, data)
	}
	for _, foreign := range []string{
		`[12.5,1700,"0",{"a":1}]`, // the four-element format of earlier v3 builds
		`["v"]`,                   // too short
		`{"version":"v"}`,         // not an array
		`[7,{"a":1}]`,             // version is not a string
		`not json`,
	} {
		if _, _, err := unmarshalSample[map[string]int](foreign); err == nil {
			t.Errorf("memo value %s must fail to decode (forces a recompute)", foreign)
		}
	}
}

// TestNewSamplerValidates: the indicator is embedded verbatim in the Redis
// memo key "lake3:m:<indicator>", so NewSampler enforces the catalog charset
// on it; a nil names function or loader is equally a programmer error.
func TestNewSamplerValidates(t *testing.T) {
	loader := func(context.Context, string, []*ListResult) (int, error) { return 0, nil }

	for _, ok := range []string{"x", "user-stats", "a/b", "A.B_c"} {
		NewSampler(ok, oneCatalog, loader) // must not panic
	}
	mustPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s: expected panic, got none", name)
			}
		}()
		fn()
	}
	for _, bad := range []string{"", "a:b", "a|b", "(paren", "has space", "中文"} {
		mustPanic("indicator "+bad, func() { NewSampler(bad, oneCatalog, loader) })
	}
	mustPanic("nil names", func() { NewSampler[string, int]("x", nil, loader) })
	mustPanic("nil loader", func() { NewSampler[string, int]("x", oneCatalog, nil) })
}

// TestSampleField pins how a key becomes its memo hash field: the JSON of
// the string or of the tuple, so no two keys can ever share a field.
func TestSampleField(t *testing.T) {
	if got, err := sampleField("c42"); err != nil || got != `"c42"` {
		t.Errorf(`string key: got %s, %v; want "c42"`, got, err)
	}
	if got, err := sampleField([2]string{"A", "c42"}); err != nil || got != `["A","c42"]` {
		t.Errorf(`pair key: got %s, %v; want ["A","c42"]`, got, err)
	}
	if got, err := sampleField([3]string{"A", "c42", "2026-11"}); err != nil || got != `["A","c42","2026-11"]` {
		t.Errorf("triple key: got %s, %v", got, err)
	}
	if got, err := sampleField([4]string{"a", "b", "c", "d"}); err != nil || got != `["a","b","c","d"]` {
		t.Errorf("quad key: got %s, %v", got, err)
	}

	// A joined string would map these two keys to the same "a/b/c".
	left, _ := sampleField([2]string{"a/b", "c"})
	right, _ := sampleField([2]string{"a", "b/c"})
	if left == right {
		t.Errorf("distinct keys share the field %s", left)
	}
	// Same strings, different tuple length: different keys, different fields.
	pair, _ := sampleField([2]string{"a", "b"})
	single, _ := sampleField("a")
	if pair == single {
		t.Errorf("a string key and a tuple key share the field %s", pair)
	}

	// An array literal that is one element short compiles with "" in the
	// missing slot; that must be an error, not a read of some other catalog.
	for name, bad := range map[string]func() (string, error){
		"empty string":       func() (string, error) { return sampleField("") },
		"short pair literal": func() (string, error) { return sampleField([2]string{"A"}) },
		"empty middle":       func() (string, error) { return sampleField([3]string{"A", "", "x"}) },
		"invalid utf-8":      func() (string, error) { return sampleField([2]string{"A", "\xff"}) },
	} {
		if got, err := bad(); err == nil {
			t.Errorf("%s: expected an error, got field %s", name, got)
		}
	}
}

// TestInputsVersion pins the validity token: every input's name, newest
// tsSeq and removal generation. A snapshot absorbing the deltas must not
// change it; a write, a removal or a different set of names must.
func TestInputsVersion(t *testing.T) {
	ts := index.TimeSeqID{Timestamp: 1700000000, SeqID: 5}
	withDeltas := &ListResult{Entries: []index.DeltaInfo{{TsSeq: index.TimeSeqID{Timestamp: 1700000000, SeqID: 4}}, {TsSeq: ts}}}
	absorbed := &ListResult{LatestSnap: &index.SnapInfo{StopTsSeq: ts}}
	empty := &ListResult{}

	names := []string{"A/c42/orders", "_common/c42/profile"}
	got := inputsVersion(names, []*ListResult{withDeltas, empty})
	if want := "A/c42/orders@1700000000_5#0,_common/c42/profile@0#0"; got != want {
		t.Fatalf("version = %q, want %q", got, want)
	}
	if after := inputsVersion(names, []*ListResult{absorbed, empty}); after != got {
		t.Errorf("a snapshot absorbing the deltas changed the version: %q -> %q", got, after)
	}

	newer := &ListResult{Entries: []index.DeltaInfo{{TsSeq: index.TimeSeqID{Timestamp: 1700000001, SeqID: 1}}}}
	if inputsVersion(names, []*ListResult{withDeltas, newer}) == got {
		t.Error("a write to the second input must change the version")
	}
	removed := &ListResult{Entries: withDeltas.Entries, removeGen: "1"}
	if inputsVersion(names, []*ListResult{removed, empty}) == got {
		t.Error("a removal generation bump must change the version")
	}
	if inputsVersion([]string{"A/c42/orders", "_common/c42/billing"}, []*ListResult{withDeltas, empty}) == got {
		t.Error("reading a different catalog must change the version")
	}
}

// TestSampleRejectsBadKeyBeforeAnything: an invalid key is reported for that
// key alone, and neither the names function nor the loader runs for it.
func TestSampleRejectsBadKeyBeforeAnything(t *testing.T) {
	c := newDeadClient(t)
	called := false
	s := NewSampler("risk",
		func(k [2]string) []string { called = true; return []string{k[0] + "/" + k[1]} },
		func(context.Context, [2]string, []*ListResult) (int, error) { called = true; return 0, nil })

	if _, err := s.Sample(context.Background(), c, [2]string{"A"}); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("short key: err = %v, want an empty-element error", err)
	}
	if called {
		t.Fatal("names/loader must not run for an invalid key")
	}
}

// TestSampleWithoutClientOrCatalogs: the remaining misuse cases are per-key
// errors, never panics.
func TestSampleWithoutClientOrCatalogs(t *testing.T) {
	loader := func(context.Context, string, []*ListResult) (int, error) { return 0, nil }

	if _, err := NewSampler("x", oneCatalog, loader).Sample(context.Background(), nil, "users"); err == nil {
		t.Error("nil Client: expected an error")
	}

	c := newDeadClient(t)
	none := NewSampler("x", func(string) []string { return nil }, loader)
	if _, err := none.Sample(context.Background(), c, "users"); err == nil || !strings.Contains(err.Error(), "reads no catalog") {
		t.Errorf("no catalogs: err = %v", err)
	}

	// A names function that produces an invalid catalog name: the listing
	// reports it, and the loader never runs.
	ran := false
	bad := NewSampler("x", func(k string) []string { return []string{k + "//profile"} },
		func(context.Context, string, []*ListResult) (int, error) { ran = true; return 0, nil })
	if _, err := bad.Sample(context.Background(), c, "users"); err == nil || !strings.Contains(err.Error(), "invalid catalog") {
		t.Errorf("invalid catalog name: err = %v", err)
	}
	if ran {
		t.Error("loader must not run when an input failed to list")
	}
}

// TestBatchSample_EmptyAndDuplicateKeys: no keys in, empty map out; a key
// given twice is one entry.
func TestBatchSample_EmptyAndDuplicateKeys(t *testing.T) {
	c := newDeadClient(t)
	s := NewSampler("x", oneCatalog, func(context.Context, string, []*ListResult) (int, error) { return 0, nil })
	if out := s.Batch(context.Background(), c, nil); len(out) != 0 {
		t.Fatalf("expected empty result, got %v", out)
	}
	// The index Redis is unreachable here, so each key reports the listing
	// error — once per distinct key.
	out := s.Batch(context.Background(), c, []string{"a", "b", "a"})
	if len(out) != 2 || out["a"] == nil || out["a"].Err == nil || out["b"] == nil || out["b"].Err == nil {
		t.Fatalf("expected one error entry per distinct key, got %+v", out)
	}
}
