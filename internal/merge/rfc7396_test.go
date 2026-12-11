package merge

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/hkloudou/lake/v3/internal/index"
)

// The tests in this file are held against RFC 7396 itself
// (https://www.rfc-editor.org/rfc/rfc7396): its example test cases, the
// example of its section 3, and the function of its section 2.

// TestRFC7396_AppendixA is Appendix A, "Example Test Cases": every row of it,
// in its order, with nothing added.
func TestRFC7396_AppendixA(t *testing.T) {
	for i, tt := range []struct{ original, patch, result string }{
		{`{"a":"b"}`, `{"a":"c"}`, `{"a":"c"}`},
		{`{"a":"b"}`, `{"b":"c"}`, `{"a":"b","b":"c"}`},
		{`{"a":"b"}`, `{"a":null}`, `{}`},
		{`{"a":"b","b":"c"}`, `{"a":null}`, `{"b":"c"}`},
		{`{"a":["b"]}`, `{"a":"c"}`, `{"a":"c"}`},
		{`{"a":"c"}`, `{"a":["b"]}`, `{"a":["b"]}`},
		{`{"a":{"b":"c"}}`, `{"a":{"b":"d","c":null}}`, `{"a":{"b":"d"}}`},
		{`{"a":[{"b":"c"}]}`, `{"a":[1]}`, `{"a":[1]}`},
		{`["a","b"]`, `["c","d"]`, `["c","d"]`},
		{`{"a":"b"}`, `["c"]`, `["c"]`},
		{`{"a":"foo"}`, `null`, `null`},
		{`{"a":"foo"}`, `"bar"`, `"bar"`},
		{`{"e":null}`, `{"a":1}`, `{"e":null,"a":1}`},
		{`[1,2]`, `{"a":"b","c":null}`, `{"a":"b"}`},
		{`{}`, `{"a":{"bb":{"ccc":null}}}`, `{"a":{"bb":{}}}`},
	} {
		// The RFC compares documents, not their text. This implementation also
		// keeps the order of members, so here the text is the same too.
		if got := merged(t, tt.original, patch("/", tt.patch)); got != tt.result {
			t.Errorf("case %d: %s patched with %s is %s, the RFC says %s", i+1, tt.original, tt.patch, got, tt.result)
		}
	}
}

// TestRFC7396_Section3 is the example of section 3, the documents spaced as
// the RFC prints them: a title changed, a member added, one removed inside
// an object, an array replaced, and a member the patch does not name.
func TestRFC7396_Section3(t *testing.T) {
	const original = `{
     "title": "Goodbye!",
     "author" : {
       "givenName" : "John",
       "familyName" : "Doe"
     },
     "tags":[ "example", "sample" ],
     "content": "This will be unchanged"
   }`
	const request = `{
     "title": "Hello!",
     "phoneNumber": "+01-123-456-7890",
     "author": {
       "familyName": null
     },
     "tags": [ "example" ]
   }`
	const result = `{
     "title": "Hello!",
     "author" : {
       "givenName" : "John"
     },
     "tags": [ "example" ],
     "content": "This will be unchanged",
     "phoneNumber": "+01-123-456-7890"
   }`
	got := merged(t, original, patch("/", request))
	if !sameJSON(got, result) {
		t.Fatalf("got %s, the RFC says %s", got, result)
	}
	// And as text: the members in the RFC's order, each value as it was written.
	if want := `{"title":"Hello!","author":{"givenName":"John"},"tags":[ "example" ],"content":"This will be unchanged","phoneNumber":"+01-123-456-7890"}`; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

// TestRFC7396_Section2 goes through the function of section 2 branch by
// branch, and through what the text below it says follows.
func TestRFC7396_Section2(t *testing.T) {
	for _, tt := range []struct{ rule, target, patch, want string }{
		// "if Patch is an Object: if Target is not an Object: Target = {}"
		{"a target that is a number is ignored", `5`, `{"a":1}`, `{"a":1}`},
		{"a target that is a string is ignored", `"s"`, `{"a":1}`, `{"a":1}`},
		{"a target that is true is ignored", `true`, `{"a":1}`, `{"a":1}`},
		{"a target that is null is ignored", `null`, `{"a":1}`, `{"a":1}`},
		{"a target that is an array is ignored", `[{"a":0}]`, `{"a":1}`, `{"a":1}`},
		{"and an empty patch then leaves an empty object", `[1,2]`, `{}`, `{}`},
		// "if Value is null: if Name exists in Target: remove the Name/Value pair"
		{"null removes a member", `{"a":1,"b":2}`, `{"a":null}`, `{"b":2}`},
		{"null for a member that is not there does nothing", `{"b":2}`, `{"a":null}`, `{"b":2}`},
		{"null removes a member whose own value is null", `{"a":null,"b":2}`, `{"a":null}`, `{"b":2}`},
		// "else: Target[Name] = MergePatch(Target[Name], Value)"
		{"a member is patched, not replaced", `{"a":{"x":1,"y":2}}`, `{"a":{"y":3}}`, `{"a":{"x":1,"y":3}}`},
		{"a member that is not there starts from nothing", `{}`, `{"a":{"x":1}}`, `{"a":{"x":1}}`},
		{"so the nulls of a new member name nothing and are not kept", `{}`, `{"a":{"x":null,"y":1}}`, `{"a":{"y":1}}`},
		{"at any depth", `{"k":0}`, `{"a":{"b":{"c":{"d":null}}}}`, `{"k":0,"a":{"b":{"c":{}}}}`},
		{"a member that is not an object is ignored like any target", `{"a":[1,2]}`, `{"a":{"x":1}}`, `{"a":{"x":1}}`},
		// "else: return Patch" — "the result will always be to replace the
		// entire target with the entire patch"
		{"a patch that is null replaces the target", `{"a":1}`, `null`, `null`},
		{"a patch that is a number replaces the target", `{"a":1}`, `5`, `5`},
		{"a patch that is an array replaces the target", `{"a":1}`, `[1,{"x":2}]`, `[1,{"x":2}]`},
		{"a member that is an array replaces the member", `{"a":{"x":1}}`, `{"a":[1]}`, `{"a":[1]}`},
		// "it is not possible to patch part of a target that is not an object,
		// such as to replace just some of the values in an array"
		{"an array is not merged with an array", `{"a":[1,2,3]}`, `{"a":[9]}`, `{"a":[9]}`},
		// The entire patch: an array is not looked into, so a null inside it,
		// or inside an object inside it, is a value and stays.
		{"a null in an array stays", `{}`, `{"a":[null,1]}`, `{"a":[null,1]}`},
		{"a null member of an object in an array stays", `{}`, `{"a":[{"b":null,"c":1}]}`, `{"a":[{"b":null,"c":1}]}`},
		{"in a patch that is an array too", `{"a":1}`, `[{"b":null}]`, `[{"b":null}]`},
		// "even if the target implementation allows multiple name/value pairs
		// with the same name, the result of the MergePatch operation on such
		// objects is not defined." Here: of a target's two, the later is the
		// member there is; a patch's two are applied one after the other.
		{"one name twice in the target", `{"a":1,"b":2,"a":3}`, `{"c":4}`, `{"b":2,"a":3,"c":4}`},
		{"one name twice in the patch", `{"a":{"x":1}}`, `{"a":{"y":2},"a":{"z":3}}`, `{"a":{"x":1,"y":2,"z":3}}`},
		{"set and then removed in one patch", `{"a":1}`, `{"a":2,"a":null}`, `{}`},
	} {
		if got := merged(t, tt.target, patch("/", tt.patch)); got != tt.want {
			t.Errorf("%s: %s patched with %s is %s, want %s", tt.rule, tt.target, tt.patch, got, tt.want)
		}
	}
}

// TestRFC7396_AtAField: a patch at a path is the RFC's function with the
// value at that path as its target. What is not there, or is not an object,
// is the target that "is not an Object".
func TestRFC7396_AtAField(t *testing.T) {
	for _, tt := range []struct{ name, base, path, patch, want string }{
		{"a field", `{"user":{"name":"Alice","age":30},"settings":{}}`, "/user", `{"age":31,"city":"NYC"}`,
			`{"user":{"name":"Alice","age":31,"city":"NYC"},"settings":{}}`},
		{"a field two levels down", `{"data":{"user":{"name":"Bob"}}}`, "/data/user", `{"email":"bob@example.com"}`,
			`{"data":{"user":{"name":"Bob","email":"bob@example.com"}}}`},
		{"a field that is not there", `{"other":"data"}`, "/user", `{"name":"Charlie"}`, `{"other":"data","user":{"name":"Charlie"}}`},
		{"a removal inside the field", `{"user":{"name":"Alice","age":30,"city":"LA"}}`, "/user", `{"age":null}`, `{"user":{"name":"Alice","city":"LA"}}`},
		{"only removals, into a field that is not there", `{}`, "/user", `{"age":null}`, `{"user":{}}`},
		{"a field that is null", `{"user":null}`, "/user", `{"a":1}`, `{"user":{"a":1}}`},
		{"a field that is a number", `{"user":5}`, "/user", `{"a":1}`, `{"user":{"a":1}}`},
		{"a field that is an array", `{"user":[1]}`, "/user", `{"a":1}`, `{"user":{"a":1}}`},
		// The patch is the field's whole new value when it is not an object.
		// At a path that is null like any other value: the field is null, not gone.
		{"a patch that is null", `{"user":{"x":2},"k":1}`, "/user", `null`, `{"user":null,"k":1}`},
		{"a patch that is an array", `{"user":{"x":2}}`, "/user/tags", `[1,{"a":null}]`, `{"user":{"x":2,"tags":[1,{"a":null}]}}`},
	} {
		if got := merged(t, tt.base, patch(tt.path, tt.patch)); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.name, got, tt.want)
		}
	}
}

// TestRFC7396_OntoNull: each of these is two writes that are valid on their
// own, the first of which leaves null where the second patches. They must
// merge as the RFC says, the null being a target that is not an object, and
// not fail every read of the catalog.
func TestRFC7396_OntoNull(t *testing.T) {
	for _, tt := range []struct {
		name, base string
		writes     []index.DeltaInfo
		want       string
	}{
		{"a field replaced by null, then patched", `{}`, []index.DeltaInfo{replace("/user", `null`), patch("/user", `{"a":1}`)}, `{"user":{"a":1}}`},
		{"the document replaced by null, then patched", `{}`, []index.DeltaInfo{replace("/", `null`), patch("/", `{"a":1}`)}, `{"a":1}`},
		{"a field patched with null, then patched", `{"user":{"x":2}}`, []index.DeltaInfo{patch("/user", `null`), patch("/user", `{"a":1}`)}, `{"user":{"a":1}}`},
		{"the document patched with null, then written into", `{"x":2}`, []index.DeltaInfo{patch("/", `null`), replace("/a/b", `1`)}, `{"a":{"b":1}}`},
	} {
		if got := merged(t, tt.base, tt.writes...); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.name, got, tt.want)
		}
	}
}

// TestRFC7396_PatchesCannotBeCombined is why Merge applies the patches one
// after another and never folds two into one first. Patching the first
// patch with the second looks like the way to combine them, and is not: the
// first one's null is a removal, and as the target of the second it is only
// a value that gets replaced, so the removal is lost and what it removed
// comes back.
func TestRFC7396_PatchesCannotBeCombined(t *testing.T) {
	const doc, first, second = `{"k":{"old":2}}`, `{"k":null}`, `{"k":{"a":1}}`

	oneAfterAnother := merged(t, doc, patch("/", first), patch("/", second))
	if oneAfterAnother != `{"k":{"a":1}}` {
		t.Fatalf("one after another: %s", oneAfterAnother)
	}
	combined := merged(t, first, patch("/", second))
	if folded := merged(t, doc, patch("/", combined)); folded == oneAfterAnother {
		t.Fatalf("the combined patch %s gave the same document: %s", combined, folded)
	} else if folded != `{"k":{"old":2,"a":1}}` {
		t.Fatalf("the combined patch %s gave %s", combined, folded)
	}
}

// mergePatch is the function of RFC 7396, section 2, on decoded values: the
// plainest way to write it, and what the real one is checked against below.
func mergePatch(target, patch any) any {
	p, isObject := patch.(map[string]any)
	if !isObject {
		return patch
	}
	t, isObject := target.(map[string]any)
	if !isObject {
		t = map[string]any{}
	}
	for name, value := range p {
		if value == nil {
			delete(t, name)
		} else {
			t[name] = mergePatch(t[name], value)
		}
	}
	return t
}

// TestRFC7396_AgreesWithTheRFCOnRandomDocuments runs sequences of random
// writes, of both kinds and at random paths, onto random documents, and
// compares the result with the same writes done the plain way: the document
// decoded into Go values, the RFC's function applied to them as written
// above, a Replace as an assignment.
func TestRFC7396_AgreesWithTheRFCOnRandomDocuments(t *testing.T) {
	r := rand.New(rand.NewSource(7396))
	names := []string{"a", "b", "c", "user", "$x", "_y"}
	var value func(depth int) string
	value = func(depth int) string {
		switch n := r.Intn(10); {
		case n < 3 && depth > 0:
			// No name twice in one object: of such objects the RFC says "the
			// result of the MergePatch operation ... is not defined".
			var members []string
			for _, i := range r.Perm(len(names))[:r.Intn(4)] {
				members = append(members, fmt.Sprintf("%q:%s", names[i], value(depth-1)))
			}
			return "{" + strings.Join(members, ",") + "}"
		case n < 4 && depth > 0:
			var items []string
			for i, n := 0, r.Intn(3); i < n; i++ {
				items = append(items, value(depth-1))
			}
			return "[" + strings.Join(items, ",") + "]"
		case n < 6:
			return "null"
		case n < 7:
			return []string{"1", "-0", "1.50", "1e3", "12345678901234567890"}[r.Intn(5)]
		case n < 8:
			return []string{`"x"`, `"<a&b>"`, `""`, `"a\/b"`}[r.Intn(4)]
		default:
			return []string{"true", "false"}[r.Intn(2)]
		}
	}
	decode := func(s string) any {
		dec := json.NewDecoder(strings.NewReader(s))
		dec.UseNumber()
		var v any
		if err := dec.Decode(&v); err != nil {
			t.Fatalf("decode %s: %v", s, err)
		}
		return v
	}
	var set func(doc any, keys []string, put func(old any) any) any
	set = func(doc any, keys []string, put func(old any) any) any {
		if len(keys) == 0 {
			return put(doc)
		}
		object, isObject := doc.(map[string]any)
		if !isObject {
			object = map[string]any{}
		}
		object[keys[0]] = set(object[keys[0]], keys[1:], put)
		return object
	}

	for i := 0; i < 20000; i++ {
		base := "{}"
		if r.Intn(4) > 0 {
			base = value(3)
		}
		want := decode(base)
		var writes []index.DeltaInfo
		var said []string
		for j, n := 0, 1+r.Intn(3); j < n; j++ {
			path := "/"
			for k, depth := 0, r.Intn(4); k < depth; k++ {
				path = strings.TrimSuffix(path, "/") + "/" + names[r.Intn(len(names))]
			}
			body := value(3)
			if r.Intn(2) == 0 {
				writes = append(writes, replace(path, body))
				want = set(want, keysOf(path), func(any) any { return decode(body) })
			} else {
				writes = append(writes, patch(path, body))
				want = set(want, keysOf(path), func(old any) any { return mergePatch(old, decode(body)) })
			}
			said = append(said, fmt.Sprintf("type %d at %s: %s", writes[j].MergeType, path, body))
		}
		wantText, err := json.Marshal(want)
		if err != nil {
			t.Fatal(err)
		}
		if got := merged(t, base, writes...); !sameJSON(got, string(wantText)) {
			t.Fatalf("on %s\n  %s\n  got  %s\n  want %s", base, strings.Join(said, "\n  "), got, wantText)
		}
	}
}
