package merge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/hkloudou/lake/v3/internal/index"
)

func delta(mt index.MergeType, path, body string) index.DeltaInfo {
	return index.DeltaInfo{MergeType: mt, Path: path, Body: []byte(body)}
}

func replace(path, body string) index.DeltaInfo { return delta(index.MergeTypeReplace, path, body) }
func patch(path, body string) index.DeltaInfo   { return delta(index.MergeTypeRFC7396, path, body) }

// merged applies the writes to base and returns the document as text.
func merged(t *testing.T, base string, writes ...index.DeltaInfo) string {
	t.Helper()
	out, err := Merge([]byte(base), writes)
	if err != nil {
		t.Fatalf("Merge(%s): %v", base, err)
	}
	return string(out)
}

// sameJSON reports whether a and b are the same JSON value: members in any
// order, spacing aside, numbers as they are written.
func sameJSON(a, b string) bool {
	decode := func(s string) (v any, ok bool) {
		dec := json.NewDecoder(strings.NewReader(s))
		dec.UseNumber()
		return v, dec.Decode(&v) == nil
	}
	x, okX := decode(a)
	y, okY := decode(b)
	return okX && okY && reflect.DeepEqual(x, y)
}

func TestMerge_Replace(t *testing.T) {
	for _, tt := range []struct{ name, base, path, body, want string }{
		{"the whole document", `{"old":"data"}`, "/", `{"new":"data"}`, `{"new":"data"}`},
		{"a field", `{"user":{"name":"Alice","age":30}}`, "/user/name", `"Bob"`, `{"user":{"name":"Bob","age":30}}`},
		{"a field four levels down", `{"data":{"user":{"profile":{"city":"LA"}}}}`, "/data/user/profile/city", `"NYC"`,
			`{"data":{"user":{"profile":{"city":"NYC"}}}}`},
		{"an object where a string was", `{"user":"simple"}`, "/user", `{"name":"Alice","age":30}`, `{"user":{"name":"Alice","age":30}}`},
		{"an array where null was", `{"items":null}`, "/items", `[1,2,3]`, `{"items":[1,2,3]}`},
		{"a number", `{"user":{"age":30}}`, "/user/age", `31`, `{"user":{"age":31}}`},
		{"null is a value like any other", `{"user":{"name":"Alice"}}`, "/user/name", `null`, `{"user":{"name":null}}`},
		{"a field that is not there is added last", `{"existing":"data"}`, "/newField", `"new value"`, `{"existing":"data","newField":"new value"}`},
		{"the objects on the way are made", `{}`, "/a/b/c", `1`, `{"a":{"b":{"c":1}}}`},
		{"a body is taken whole, its nulls included", `{"user":1}`, "/user", `{"a":null,"b":[{"c":null}]}`, `{"user":{"a":null,"b":[{"c":null}]}}`},
		{"the space around a body is dropped, the space inside it kept", `{}`, "/a", " [1, 2]\n", `{"a":[1, 2]}`},
		{"on no document at all", ``, "/a", `1`, `{"a":1}`},
	} {
		if got := merged(t, tt.base, replace(tt.path, tt.body)); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.name, got, tt.want)
		}
	}
}

// TestMerge_SlashIsTheOnlySeparator: a path is split at "/" and nowhere
// else, so a "." or a "-" is part of a key. "/a.b" is the member named "a.b"
// and "/a/b" is the member "b" of the member "a": two different places, and
// a write to one leaves the other alone.
func TestMerge_SlashIsTheOnlySeparator(t *testing.T) {
	const base = `{"a":{"b":1},"a.b":{"old":true}}`
	for _, tt := range []struct {
		name  string
		write index.DeltaInfo
		want  string
	}{
		{"a replace at /a/b", replace("/a/b", `9`), `{"a":{"b":9},"a.b":{"old":true}}`},
		{"a replace at /a.b", replace("/a.b", `9`), `{"a":{"b":1},"a.b":9}`},
		{"a patch at /a/b", patch("/a/b", `{"x":1}`), `{"a":{"b":{"x":1}},"a.b":{"old":true}}`},
		{"a patch at /a.b", patch("/a.b", `{"x":1}`), `{"a":{"b":1},"a.b":{"old":true,"x":1}}`},
		{"below a key with a dot", replace("/a.b/c.d", `9`), `{"a":{"b":1},"a.b":{"old":true,"c.d":9}}`},
		{"a key with a dot that is not there", replace("/v1.2", `9`), `{"a":{"b":1},"a.b":{"old":true},"v1.2":9}`},
		{"a key with a hyphen", replace("/a-b", `9`), `{"a":{"b":1},"a.b":{"old":true},"a-b":9}`},
	} {
		if got := merged(t, base, tt.write); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.name, got, tt.want)
		}
	}
}

// TestMerge_WhatIsInTheWayBecomesAnObject: a write below a value that is not
// an object replaces that value by an object, whatever it was, and so does a
// write into a document that is not one. Every such sequence is made of
// writes that are valid on their own, so none of them may fail a read.
func TestMerge_WhatIsInTheWayBecomesAnObject(t *testing.T) {
	for _, inTheWay := range []string{`5`, `"s"`, `true`, `null`, `[1,2]`, `[]`} {
		base := `{"user":` + inTheWay + `,"k":1}`
		if got, want := merged(t, base, replace("/user/name", `"x"`)), `{"user":{"name":"x"},"k":1}`; got != want {
			t.Errorf("replace below %s: got %s, want %s", inTheWay, got, want)
		}
		if got, want := merged(t, base, patch("/user/name", `{"a":1}`)), `{"user":{"name":{"a":1}},"k":1}`; got != want {
			t.Errorf("patch below %s: got %s, want %s", inTheWay, got, want)
		}
		if got, want := merged(t, inTheWay, replace("/name", `"x"`)), `{"name":"x"}`; got != want {
			t.Errorf("replace into the document %s: got %s, want %s", inTheWay, got, want)
		}
		if got, want := merged(t, `{}`, replace("/", inTheWay), patch("/a/b", `{"c":1}`)), `{"a":{"b":{"c":1}}}`; got != want {
			t.Errorf("the document replaced by %s, then patched below: got %s, want %s", inTheWay, got, want)
		}
	}
}

// TestMerge_WhatAWriteDoesNotTouchStaysAsWritten: a member no write goes
// into comes out byte for byte as it went in. Each value here is one that a
// round trip through Go values would change, or could.
func TestMerge_WhatAWriteDoesNotTouchStaysAsWritten(t *testing.T) {
	u := "\\" + "u" // a JSON unicode escape, spelled so that nothing decodes it on the way here
	for _, value := range []string{
		`12345678901234567890`,              // past int64
		`9007199254740993`,                  // past what a float64 holds exactly
		`1.50`, `0.10`, `1e3`, `1E+2`, `-0`, // spellings a number type does not keep
		`1e400`, // past float64
		`3.141592653589793238462643383279`,
		`[]`, `{}`, `null`, `{"a":null,"b":[null]}`,
		`"<a href=\"x\">&</a>"`,              // characters an HTML-safe encoder escapes
		`"caf` + u + `00e9"`,                 // an escape that could be written as the character
		`"café"`,                             // and the character itself
		`"` + u + `d83d` + u + `de00"`,       // a surrogate pair
		`"` + u + `d83d"`,                    // half of one: not a character at all
		"\"a\xffb\"",                         // a byte that is not UTF-8
		`"a\/b"`,                             // an escape nothing requires
		"\"a" + string(rune(0x2028)) + "b\"", // a character some encoders escape
		`{"z":1,"a":2,"m":3}`,                // members not in alphabetical order
		`{ "a" : [ 1 , 2 ] }`,                // spacing
		`{"a":1,"a":2}`,                      // one name twice
		`{"":1,"a.b":2,"c/d":3}`,             // names a path could not spell
	} {
		base := `{"k":` + value + `,"z":1}`
		for name, write := range map[string]index.DeltaInfo{
			"a replace of another field":    replace("/t", `1`),
			"a patch of the document":       patch("/", `{"t":1}`),
			"a patch of another field":      patch("/o", `{"t":1}`),
			"a replace below another field": replace("/o/p/q", `1`),
		} {
			if got, want := merged(t, base, write), `{"k":`+value+`,"z":1,`; !strings.HasPrefix(got, want) {
				t.Errorf("%s, with %q in the document:\n  got  %q\n  want it to begin with %q", name, value, got, want)
			}
		}
	}
}

// TestMerge_MembersKeepTheirOrder: a member that is written to stays where it
// is, a new one goes to the end, and so does one that was removed and is set
// again.
func TestMerge_MembersKeepTheirOrder(t *testing.T) {
	const base = `{"z":1,"a":2,"m":3}`
	for _, tt := range []struct {
		name   string
		writes []index.DeltaInfo
		want   string
	}{
		{"replaced in place", []index.DeltaInfo{replace("/a", `9`)}, `{"z":1,"a":9,"m":3}`},
		{"patched in place", []index.DeltaInfo{patch("/", `{"a":9}`)}, `{"z":1,"a":9,"m":3}`},
		{"a new member is last", []index.DeltaInfo{replace("/b", `9`)}, `{"z":1,"a":2,"m":3,"b":9}`},
		{"a patch's new members come in its order", []index.DeltaInfo{patch("/", `{"m":null,"q":{"y":1,"x":2},"b":0}`)}, `{"z":1,"a":2,"q":{"y":1,"x":2},"b":0}`},
		{"removed and set again", []index.DeltaInfo{patch("/", `{"a":null}`), patch("/", `{"a":5}`)}, `{"z":1,"m":3,"a":5}`},
		{"everything removed", []index.DeltaInfo{patch("/", `{"z":null,"a":null,"m":null}`)}, `{}`},
	} {
		if got := merged(t, base, tt.writes...); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.name, got, tt.want)
		}
	}
}

// TestMerge_ABodyThatIsNotJSONFails: a body is a client's upload that Lake
// never looked at. One that is not JSON must fail the merge, for either kind
// of write and at any path: put into the document as it is, it would make
// the document, and the snapshot saved from it, not JSON either.
func TestMerge_ABodyThatIsNotJSONFails(t *testing.T) {
	for _, body := range []string{`{invalid`, `not json`, `{"a":1}garbage`, `{"a":1}{"b":2}`, " \n", `[1,`, `'a'`} {
		for _, write := range []index.DeltaInfo{replace("/", body), replace("/f", body), patch("/", body), patch("/f/g", body)} {
			if out, err := Merge([]byte(`{"x":1}`), []index.DeltaInfo{write}); err == nil {
				t.Errorf("type %d at %s accepted the body %q: %s", write.MergeType, write.Path, body, out)
			}
		}
	}
	if _, err := Merge([]byte(`{}`), []index.DeltaInfo{replace("/f", ``)}); err == nil || !strings.Contains(err.Error(), "missing body") {
		t.Errorf("a write without a body: %v", err)
	}
	if _, err := Merge([]byte(`{}`), []index.DeltaInfo{delta(3, "/f", `1`)}); err == nil || !strings.Contains(err.Error(), "unknown merge type") {
		t.Errorf("a merge type there is none of: %v", err)
	}
}

// TestMerge_ADocumentIsNeverNestedDeeperThanItCanBeRead: encoding/json reads
// a document 10000 levels deep and no further. A body that deep is valid on
// its own, and a write puts it below the keys of its path: the write is
// refused, as any body that cannot be used is, so that no document is merged
// — and no snapshot saved — that a decoding read could not read.
func TestMerge_ADocumentIsNeverNestedDeeperThanItCanBeRead(t *testing.T) {
	arrays := func(n int) string { return strings.Repeat("[", n) + "0" + strings.Repeat("]", n) }
	objects := func(n int) string { return strings.Repeat(`{"k":`, n) + "0" + strings.Repeat("}", n) }
	for _, tt := range []struct {
		name  string
		write index.DeltaInfo
		fits  bool
	}{
		{"the deepest document there is, as the document", replace("/", arrays(maxDepth)), true},
		{"one level more is not JSON to the decoder", replace("/", arrays(maxDepth+1)), false},
		{"a field takes one level", replace("/a", arrays(maxDepth-1)), true},
		{"so the deepest value does not fit under it", replace("/a", arrays(maxDepth)), false},
		{"three keys take three", replace("/a/b/c", arrays(maxDepth-3)), true},
		{"and no less", replace("/a/b/c", arrays(maxDepth-2)), false},
		{"a patch at a field", patch("/a", objects(200)), true},
		{"a patch too deep for its field", patch("/a", objects(maxDepth)), false},
		{"an array in a patch counts too", patch("/a/b", `{"x":`+arrays(maxDepth-2)+`}`), false},
	} {
		out, err := Merge([]byte(`{"z":1}`), []index.DeltaInfo{tt.write})
		switch {
		case tt.fits && err != nil:
			t.Errorf("%s: %v", tt.name, err)
		case tt.fits:
			var doc any
			if err := json.Unmarshal(out, &doc); err != nil {
				t.Errorf("%s: merged, and the document cannot be read: %v", tt.name, err)
			}
		case err == nil:
			t.Errorf("%s: merged into a document of %d bytes; json.Valid says %v", tt.name, len(out), json.Valid(out))
		}
	}
	// A patch goes where the target's members are, so it is measured the same
	// way. (Merging one this deep is slow — it is opened level by level — so
	// only the measuring is done here.)
	if !fits([]byte(objects(maxDepth-1)), 1) || fits([]byte(objects(maxDepth)), 1) || !fits([]byte(objects(maxDepth)), 0) {
		t.Error("a patch is not measured as a replace of the same depth is")
	}
	// The error says what is wrong with the body, and Merge says whose it is.
	_, err := Merge([]byte(`{}`), []index.DeltaInfo{{MergeType: index.MergeTypeReplace, Path: "/a", Body: []byte(arrays(maxDepth)),
		TsSeq: index.TimeSeqID{Timestamp: 1700000000, SeqID: 2}, URI: "oss://b/deep.dat"}})
	for _, want := range []string{"nested too deep", "1700000000_2", "oss://b/deep.dat"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("the error must say %q: %v", want, err)
		}
	}
}

// A single unappliable delta fails the whole merge (it is replayed on every
// read). The error must name the offending delta — tsSeq and uri — so an
// operator can locate it and remove it with RemoveDelta.
func TestMerge_ErrorIdentifiesOffendingDelta(t *testing.T) {
	entries := []index.DeltaInfo{
		{MergeType: index.MergeTypeReplace, Path: "/ok", Body: []byte(`"v"`),
			TsSeq: index.TimeSeqID{Timestamp: 1700000000, SeqID: 1}, URI: "oss://b/good.dat"},
		{MergeType: index.MergeTypeRFC7396, Path: "/", Body: []byte(`{not json`),
			TsSeq: index.TimeSeqID{Timestamp: 1700000005, SeqID: 7}, URI: "oss://b/poison.dat"},
	}
	_, err := Merge([]byte(`{}`), entries)
	if err == nil {
		t.Fatal("expected merge to fail on the unappliable delta")
	}
	msg := err.Error()
	for _, want := range []string{"1700000005_7", "oss://b/poison.dat"} {
		if !strings.Contains(msg, want) {
			t.Errorf("merge error must contain %q to be diagnosable; got: %s", want, msg)
		}
	}
}

// TestMerge_ADocumentThatIsNotJSONFails: the base is a snapshot Lake wrote
// and trusts, so it is not checked up front; but a write that goes into a
// broken one must end in an error that says the document is at fault, not in
// a panic or in a document that is half of each.
func TestMerge_ADocumentThatIsNotJSONFails(t *testing.T) {
	for _, base := range []string{`{"a":`, `{"a":1`, `{"a" 1}`, `{"a":1,}`, `{1:2}`, `{"a":{"b":}}`, `{`} {
		for _, write := range []index.DeltaInfo{replace("/f", `1`), patch("/", `{"f":1}`), patch("/f", `{"g":1}`)} {
			out, err := Merge([]byte(base), []index.DeltaInfo{write})
			if err == nil || !strings.Contains(err.Error(), "the document before this write is not valid JSON") {
				t.Errorf("type %d at %s into %q: %s, %v", write.MergeType, write.Path, base, out, err)
			}
		}
	}
}

// TestMerge_NeverSharesMemoryWithABody: the merged document is the caller's
// to change, and the bodies stay memoised on the ListResult. Whatever a
// write did with its body — became the document, a member of it, or one of
// the literals a patch may be — changing the result must not change it.
func TestMerge_NeverSharesMemoryWithABody(t *testing.T) {
	for _, tt := range []struct{ name, path, body string }{
		{"a replace of the document", "/", `{"a":1}`},
		{"a replace of a field", "/f", `{"a":1}`},
		{"a patch of the document", "/", `{"a":[1,2]}`},
		{"a patch of a field", "/f", `{"a":[1,2]}`},
		{"a patch that is null", "/", `null`},
		{"a patch that is a number", "/", `5`},
		{"a patch that is a string", "/", `"hello"`},
		{"a patch that is an array", "/", `[1,2]`},
	} {
		for _, mt := range []index.MergeType{index.MergeTypeReplace, index.MergeTypeRFC7396} {
			body := []byte(tt.body)
			out, err := Merge([]byte(`{"x":1}`), []index.DeltaInfo{{MergeType: mt, Path: tt.path, Body: body}})
			if err != nil {
				t.Fatalf("%s (type %d): %v", tt.name, mt, err)
			}
			for i := range out {
				out[i] = 'X'
			}
			if string(body) != tt.body {
				t.Errorf("%s (type %d): changing the merged document changed the body to %s", tt.name, mt, body)
			}
		}
	}
}

func TestMerge_WithoutWritesIsTheBase(t *testing.T) {
	base := []byte(`{ "a" : 1 }`)
	out, err := Merge(base, nil)
	if err != nil || !bytes.Equal(out, base) {
		t.Fatalf("Merge = %s, %v", out, err)
	}
}

func TestKeysOf(t *testing.T) {
	for path, want := range map[string][]string{
		"/":                 nil,
		"/user":             {"user"},
		"/user/profile":     {"user", "profile"},
		"/a/b/c/d/e":        {"a", "b", "c", "d", "e"},
		"/_private/$config": {"_private", "$config"},
		"/user123/item456":  {"user123", "item456"},
		"/a.b":              {"a.b"},
		"/a.b/c-d":          {"a.b", "c-d"},
	} {
		if got := keysOf(path); !reflect.DeepEqual(got, want) {
			t.Errorf("keysOf(%q) = %q, want %q", path, got, want)
		}
	}
}

// TestMerge_TheResultHoldsNoMoreMemoryThanItIs: the result is the caller's
// to keep, so its capacity is its length, give or take a little — not the
// size of everything that was merged. Fifty writes that each replace the
// document leave one document's worth, not fifty.
func TestMerge_TheResultHoldsNoMoreMemoryThanItIs(t *testing.T) {
	body := `{"blob":"` + strings.Repeat("x", 10_000) + `"}`
	var replaced, patched, grown []index.DeltaInfo
	for i := 0; i < 50; i++ {
		replaced = append(replaced, replace("/", body))
		patched = append(patched, patch("/k", body))
		grown = append(grown, replace(fmt.Sprintf("/k%d", i), body))
	}
	for name, writes := range map[string][]index.DeltaInfo{
		"the document replaced fifty times": replaced,
		"one field patched fifty times":     patched,
		"fifty fields added":                grown,
		"a key that needs escaping":         {patch("/", `{"a \"quoted\" key":1,"plain":2}`)},
	} {
		out, err := Merge([]byte(body), writes)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if spare := cap(out) - len(out); spare > len(out)/2 {
			t.Errorf("%s: %d bytes long in %d bytes of memory", name, len(out), cap(out))
		}
	}
}
