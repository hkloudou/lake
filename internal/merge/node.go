package merge

import (
	"bytes"
	"encoding/json"
	"errors"
)

var null = []byte("null")

// node is one JSON value: the text it was written as, or, once a write has
// gone into it, an object's members in their order. A member is itself a
// node, so a document is opened only along the paths its writes take.
type node struct {
	raw     []byte         // the value as written; nil once opened
	members []member       // of an opened object, in order; a removed one has no value
	index   map[string]int // where in members a key is
}

type member struct {
	key   string
	value *node
}

// open takes the value apart into its members. A value that is not an object
// becomes an empty one: both kinds of write make that of whatever is in
// their way, as RFC 7396 does of a target that is not an object.
func (n *node) open() error {
	raw := n.raw
	if raw == nil {
		return nil
	}
	n.raw, n.members, n.index = nil, nil, map[string]int{}
	if raw[0] != '{' {
		return nil
	}
	return eachMember(raw, func(key string, value []byte) error {
		n.remove(key) // of two members with one name, the later is the one
		n.index[key] = len(n.members)
		n.members = append(n.members, member{key, &node{raw: value}})
		return nil
	})
}

// eachMember calls fn for the members of the object that raw is, in their
// order. The value it passes is that member's text exactly as written, and
// fn may keep it.
//
// This is the one place a document is parsed, and the standard library's
// decoder does it: a key is decoded, a value is only measured.
func eachMember(raw []byte, fn func(key string, value []byte) error) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if _, err := dec.Token(); err != nil { // the "{"
		return err
	}
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		if !ok {
			return errors.New("an object's member has no name")
		}
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return err
		}
		if err := fn(key, value); err != nil {
			return err
		}
	}
	_, err := dec.Token() // the "}"
	return err
}

// member returns the member of an opened object that key names, adding it,
// as null, when there is none.
func (n *node) member(key string) *node {
	if i, ok := n.index[key]; ok {
		return n.members[i].value
	}
	n.index[key] = len(n.members)
	n.members = append(n.members, member{key, &node{raw: null}})
	return n.members[len(n.members)-1].value
}

func (n *node) remove(key string) {
	if i, ok := n.index[key]; ok {
		n.members[i].value = nil
		delete(n.index, key)
	}
}

// write appends the value as JSON: its text when it was never opened, its
// members when it was.
func (n *node) write(out *bytes.Buffer) {
	if n.raw != nil {
		out.Write(n.raw)
		return
	}
	out.WriteByte('{')
	first := true
	for _, m := range n.members {
		if m.value == nil {
			continue
		}
		if !first {
			out.WriteByte(',')
		}
		first = false
		writeKey(out, m.key)
		out.WriteByte(':')
		m.value.write(out)
	}
	out.WriteByte('}')
}

// size is how many bytes write appends, a few short where a key needs
// escaping.
func (n *node) size() int {
	if n.raw != nil {
		return len(n.raw)
	}
	size := len("{}")
	for _, m := range n.members {
		if m.value != nil {
			size += len(`"":,`) + len(m.key) + m.value.size()
		}
	}
	return size
}

// writeKey appends a key as a JSON string: as it stands when nothing in it
// needs escaping, which is nearly every key there is.
func writeKey(out *bytes.Buffer, key string) {
	for i := 0; i < len(key); i++ {
		if c := key[i]; c < 0x20 || c > 0x7e || c == '"' || c == '\\' {
			enc := json.NewEncoder(out)
			enc.SetEscapeHTML(false)
			_ = enc.Encode(key)         // a string always encodes
			out.Truncate(out.Len() - 1) // the encoder ends with a newline
			return
		}
	}
	out.WriteByte('"')
	out.WriteString(key)
	out.WriteByte('"')
}
