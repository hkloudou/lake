// Package merge replays a catalog's writes onto a base document. A write is
// one of two kinds: a Replace puts a value at a path, an RFC 7396 write
// merges a JSON Merge Patch into what is there.
//
// It is written on encoding/json alone, and it never turns a document into
// Go values. A document stays the bytes it was written as; only an object
// that a write goes into is taken apart, one level at a time, into its
// members (see node). So what no write touches comes out byte for byte as it
// went in — its numbers, its escapes, its spacing, the order of its members —
// and a document is read once however many writes there are to apply.
package merge

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/hkloudou/lake/v3/internal/index"
)

// Merge applies the entries to baseData in order and returns the merged
// document. Entries must have Body populated. The result never shares memory
// with an entry's Body, so a caller may change it while the bodies stay
// memoised on the ListResult.
//
// The writes are applied one after another, each to the result of the one
// before: merge patches cannot be combined first and applied once
// (TestRFC7396_PatchesCannotBeCombined).
func Merge(baseData []byte, entries []index.DeltaInfo) ([]byte, error) {
	if len(entries) == 0 {
		return baseData, nil
	}
	doc := &node{raw: bytes.TrimSpace(baseData)}
	if len(doc.raw) == 0 {
		doc.raw = null
	}
	for _, e := range entries {
		if len(e.Body) == 0 {
			return nil, fmt.Errorf("missing body data for delta entry: path=%s, tsSeq=%s", e.Path, e.TsSeq)
		}
		if err := doc.apply(e); err != nil {
			// Name the exact offending delta: one unappliable body fails every
			// read of the catalog, and this tsSeq is what RemoveDelta takes.
			return nil, fmt.Errorf("merge failed (path=%s tsSeq=%s uri=%s type=%d): %w",
				e.Path, e.TsSeq, e.URI, e.MergeType, err)
		}
	}
	// The buffer is made the size of what goes into it, and not of everything
	// that came in: a write that replaces what earlier ones wrote would
	// otherwise leave the caller holding all of their bodies' worth of memory.
	var out bytes.Buffer
	out.Grow(doc.size())
	doc.write(&out)
	return out.Bytes(), nil
}

// apply does one write. The body is a client's upload that nothing has looked
// at yet, and a Replace puts it into the document as it is, so it is checked
// here: a body that is not JSON would otherwise make the document, and the
// snapshot saved from it, not JSON either.
func (n *node) apply(e index.DeltaInfo) error {
	keys := keysOf(e.Path)
	if !json.Valid(e.Body) {
		return errors.New("the body is not valid JSON")
	}
	if !fits(e.Body, len(keys)) {
		return fmt.Errorf("the body is nested too deep to stand at this path: a document goes %d levels deep at most", maxDepth)
	}
	target := n
	for _, key := range keys {
		if err := target.open(); err != nil {
			return fmt.Errorf("the document before this write is not valid JSON: %w", err)
		}
		target = target.member(key)
	}
	switch body := bytes.TrimSpace(e.Body); e.MergeType {
	case index.MergeTypeReplace:
		*target = node{raw: body}
		return nil
	case index.MergeTypeRFC7396:
		if err := target.patch(body); err != nil {
			return fmt.Errorf("the document before this write is not valid JSON: %w", err)
		}
		return nil
	default:
		return fmt.Errorf("unknown merge type: %d", e.MergeType)
	}
}

// maxDepth is how deep encoding/json reads a document. One nested further is
// refused by its decoder as a whole, though every part of it is valid.
const maxDepth = 10000

// fits reports whether body can stand depth objects down and the document
// still be one the decoder reads. A body is valid on its own up to maxDepth
// levels, and a write puts it below the keys of its path; left unchecked,
// the document would merge, be saved as a snapshot, and then fail every
// decoding read, with the write that caused it gone into the snapshot.
//
// What a write adds never ends up deeper than its path and its own depth
// together, a patch included: its members go where the target's are. And a
// value cannot nest deeper than half its length, so nearly every body is
// known to fit without being looked at a second time.
func fits(body []byte, depth int) bool {
	if depth == 0 || depth+len(body)/2 < maxDepth {
		return true
	}
	under := make([]byte, 0, len(body)+2*depth)
	under = append(under, bytes.Repeat([]byte{'['}, depth)...)
	under = append(under, body...)
	under = append(under, bytes.Repeat([]byte{']'}, depth)...)
	return json.Valid(under)
}

// keysOf splits a validated field path into the keys it walks: "/" is the
// document itself, "/user/profile" is "user", then "profile". "/" is the
// only separator there is, so a key is used as it stands.
func keysOf(path string) []string {
	if path = strings.TrimPrefix(path, "/"); path == "" {
		return nil
	}
	return strings.Split(path, "/")
}
