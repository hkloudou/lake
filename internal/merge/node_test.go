package merge

import (
	"bytes"
	"testing"
)

func written(n *node) string {
	var out bytes.Buffer
	n.write(&out)
	return out.String()
}

// TestNode_Open: an opened object is its members in their order, each with
// the text it was written as; what is not an object opens as an empty one.
func TestNode_Open(t *testing.T) {
	for raw, want := range map[string]string{
		`{}`:                            `{}`,
		`{"a":1}`:                       `{"a":1}`,
		`{ "a" : 1 , "b" : [ 1 , 2 ] }`: `{"a":1,"b":[ 1 , 2 ]}`, // the object's own spacing goes, a member's stays
		`{"z":{"y":1,"x":2},"a":"s"}`:   `{"z":{"y":1,"x":2},"a":"s"}`,
		`{"a":1,"b":2,"a":3}`:           `{"b":2,"a":3}`, // one name twice: the later is the one
		`{"a":1,"a":2,"a":3}`:           `{"a":3}`,
		`5`:                             `{}`,
		`"s"`:                           `{}`,
		`null`:                          `{}`,
		`[{"a":1}]`:                     `{}`,
	} {
		n := &node{raw: []byte(raw)}
		if err := n.open(); err != nil {
			t.Errorf("open(%s): %v", raw, err)
		} else if got := written(n); got != want {
			t.Errorf("open(%s) writes %s, want %s", raw, got, want)
		}
		if err := n.open(); err != nil || written(n) != want {
			t.Errorf("open(%s) a second time: %s, %v", raw, written(n), err)
		}
	}
	for _, broken := range []string{`{`, `{"a"`, `{"a":`, `{"a":1`, `{"a":1,}`, `{"a" 1}`, `{1:2}`, `{"a":tru}`, `{"a":[1,}`, `{"a":"b}`} {
		if n := (&node{raw: []byte(broken)}); n.open() == nil {
			t.Errorf("open(%s) succeeded: %s", broken, written(n))
		}
	}
}

// TestNode_MemberAndRemove: a member that is asked for and is not there is
// added as null, after the others; a removed one is gone from what is
// written and can be added again.
func TestNode_MemberAndRemove(t *testing.T) {
	n := &node{raw: []byte(`{"a":1,"b":2}`)}
	if err := n.open(); err != nil {
		t.Fatal(err)
	}
	if got := string(n.member("a").raw); got != `1` {
		t.Errorf(`member("a") = %s`, got)
	}
	if got := string(n.member("c").raw); got != `null` || written(n) != `{"a":1,"b":2,"c":null}` {
		t.Errorf(`member("c") = %s, the object %s`, got, written(n))
	}
	n.remove("a")
	n.remove("nothing")
	if got := written(n); got != `{"b":2,"c":null}` {
		t.Errorf("after a removal: %s", got)
	}
	*n.member("a") = node{raw: []byte(`7`)}
	n.remove("b")
	n.remove("c")
	if got := written(n); got != `{"a":7}` {
		t.Errorf("after adding it again: %s", got)
	}
}

// TestWriteKey: a key is written as the JSON string it is, whatever is in it.
func TestWriteKey(t *testing.T) {
	for key, want := range map[string]string{
		"name":                      `"name"`,
		"":                          `""`,
		"a b":                       `"a b"`,
		"a.b/c$_~":                  `"a.b/c$_~"`,
		"<a&b>":                     `"<a&b>"`,
		`say "hi"`:                  `"say \"hi\""`,
		`back\slash`:                `"back\\slash"`,
		"tab\there":                 `"tab\there"`,
		"line\nbreak":               `"line\nbreak"`,
		"café":                      `"café"`,
		string(rune(0x1F600)):       `"` + string(rune(0x1F600)) + `"`,
		"a" + string(rune(1)) + "b": `"a` + "\\" + `u0001b"`,
	} {
		var out bytes.Buffer
		out.WriteString("{")
		writeKey(&out, key)
		if got := out.String()[1:]; got != want {
			t.Errorf("writeKey(%q) = %s, want %s", key, got, want)
		}
	}
}
