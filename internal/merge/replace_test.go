package merge

import (
	"encoding/json"
	"testing"

	"github.com/hkloudou/lake/v3/internal/index"
)

func TestReplace(t *testing.T) {
	tests := []struct {
		name     string
		original string
		data     string
		field    string
		expected string
	}{
		{
			name:     "replace entire document",
			original: `{"old":"data"}`,
			data:     `{"new":"data"}`,
			field:    "",
			expected: `{"new":"data"}`,
		},
		{
			name:     "replace field value",
			original: `{"user":{"name":"Alice","age":30}}`,
			data:     `"Bob"`,
			field:    "user.name",
			expected: `{"user":{"name":"Bob","age":30}}`,
		},
		{
			name:     "replace nested field",
			original: `{"data":{"user":{"profile":{"city":"LA"}}}}`,
			data:     `"NYC"`,
			field:    "data.user.profile.city",
			expected: `{"data":{"user":{"profile":{"city":"NYC"}}}}`,
		},
		{
			name:     "replace with object",
			original: `{"user":"simple"}`,
			data:     `{"name":"Alice","age":30}`,
			field:    "user",
			expected: `{"user":{"name":"Alice","age":30}}`,
		},
		{
			name:     "replace with array",
			original: `{"items":null}`,
			data:     `[1,2,3]`,
			field:    "items",
			expected: `{"items":[1,2,3]}`,
		},
		{
			name:     "replace non-existent field (creates it)",
			original: `{"existing":"data"}`,
			data:     `"new value"`,
			field:    "newField",
			expected: `{"existing":"data","newField":"new value"}`,
		},
		{
			name:     "replace with number",
			original: `{"user":{"age":30}}`,
			data:     `31`,
			field:    "user.age",
			expected: `{"user":{"age":31}}`,
		},
		{
			name:     "replace with null",
			original: `{"user":{"name":"Alice"}}`,
			data:     `null`,
			field:    "user.name",
			expected: `{"user":{"name":null}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := replace([]byte(tt.original), []byte(tt.data), tt.field)
			if err != nil {
				t.Fatalf("Merge failed: %v", err)
			}

			// Normalize JSON for comparison
			var expectedNorm, resultNorm interface{}
			json.Unmarshal([]byte(tt.expected), &expectedNorm)
			json.Unmarshal(result, &resultNorm)

			expectedJSON, _ := json.Marshal(expectedNorm)
			resultJSON, _ := json.Marshal(resultNorm)

			if string(expectedJSON) != string(resultJSON) {
				t.Errorf("Result mismatch:\n  Expected: %s\n  Got:      %s", expectedJSON, resultJSON)
			}
		})
	}
}

func TestReplace_RejectsInvalidRootJSON(t *testing.T) {
	if _, err := replace([]byte(`{"old":"data"}`), []byte(`not json`), ""); err == nil {
		t.Fatal("root replace must reject invalid JSON")
	}
}

// TestReplace_RejectsInvalidFieldJSON pins the guard on the FIELD
// replace path: bodies are client uploads Lake never inspected, and
// sjson.SetRawBytes splices raw bytes verbatim — without the validation an
// invalid body silently corrupts the merged document (err == nil, doc no
// longer JSON) instead of failing with the offending delta identified.
func TestReplace_RejectsInvalidFieldJSON(t *testing.T) {
	for _, bad := range []string{`{invalid`, `not json`, ``, `{"a":1}garbage`} {
		res, err := replace([]byte(`{"x":1}`), []byte(bad), "f")
		if err == nil {
			t.Fatalf("field replace accepted invalid body %q → %q", bad, res)
		}
	}
}

// TestMergeRootReplaceDoesNotAliasBody: the merged document a caller may
// mutate must never share backing with the delta Body retained on the
// ListResult.
func TestMergeRootReplaceDoesNotAliasBody(t *testing.T) {
	body := []byte(`{"a":1}`)
	entries := []index.DeltaInfo{{MergeType: index.MergeTypeReplace, Path: "/", Body: body}}
	out, err := Merge([]byte(`{}`), entries)
	if err != nil {
		t.Fatal(err)
	}
	if &out[0] == &body[0] {
		t.Fatal("root Replace returned the delta Body slice itself")
	}
	out[1] = 'X'
	if string(body) != `{"a":1}` {
		t.Fatalf("mutating the merged doc corrupted the delta Body: %s", body)
	}
}
