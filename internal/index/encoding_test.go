package index

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/hkloudou/lake/v3/internal/utils"
)

const testURI = "oss://my-bucket/users/0123456789abcdef.dat"

// mkMember builds a delta member the way the notify Lua script does:
// a JSON array [mergeType, fieldPath, tsSeq, uri].
func mkMember(mt int, path, tsSeq, uri string) string {
	b, _ := json.Marshal([]any{mt, path, tsSeq, uri})
	return string(b)
}

func TestDecodeMember(t *testing.T) {
	u := testURI
	tests := []struct {
		member          string
		score           float64
		expectField     string
		expectMergeType MergeType
		expectTsSeq     TimeSeqID
		expectURI       string
		expectError     bool
	}{
		{mkMember(1, "/user/name", "1700000000_1", u), 1700000000.000001, "/user/name", MergeTypeReplace, TimeSeqID{1700000000, 1}, u, false},
		{mkMember(2, "/profile", "1700000000_2", u), 1700000000.000002, "/profile", MergeTypeRFC7396, TimeSeqID{1700000000, 2}, u, false},
		{mkMember(1, "/"+strings.Repeat("a", utils.MaxFieldPathLen+64), "1700000000_3", u), 1700000000.000003, "", 0, TimeSeqID{}, "", true}, // path over cap
		// Invalid formats
		{"not json", 0, "", 0, TimeSeqID{}, "", true},
		{`[1,"/x"]`, 0, "", 0, TimeSeqID{}, "", true},                                            // too few elements
		{`[1,"/x","1700000000_1","oss://b/k","extra"]`, 0, "", 0, TimeSeqID{}, "", true},         // too many
		{mkMember(0, "/x", "1700000000_1", u), 0, "", 0, TimeSeqID{}, "", true},                  // merge type 0
		{mkMember(3, "/x", "1700000000_1", u), 0, "", 0, TimeSeqID{}, "", true},                  // merge type 3 (RFC6902 removed)
		{mkMember(1, "x", "1700000000_1", u), 1700000000.000001, "", 0, TimeSeqID{}, "", true},   // bad path (no leading /)
		{mkMember(1, "/x", "invalid", u), 0, "", 0, TimeSeqID{}, "", true},                       // bad tsSeq
		{mkMember(1, "/x", "1700000000_1", ""), 1700000000.000001, "", 0, TimeSeqID{}, "", true}, // empty uri
		{mkMember(1, "/x", "1700000000_1", u), 1700000000.000002, "", 0, TimeSeqID{}, "", true},  // score mismatch
	}
	for _, tt := range tests {
		d, err := DecodeDeltaMember(tt.member, tt.score)
		if tt.expectError {
			if err == nil {
				t.Errorf("DecodeDeltaMember(%q, %.6f) expected error, got nil", tt.member, tt.score)
			}
			continue
		}
		if err != nil {
			t.Errorf("DecodeDeltaMember(%q, %.6f) unexpected error: %v", tt.member, tt.score, err)
			continue
		}
		if d.Path != tt.expectField || d.MergeType != tt.expectMergeType || d.TsSeq != tt.expectTsSeq || d.URI != tt.expectURI {
			t.Errorf("DecodeDeltaMember(%q) = (path=%q, type=%d, tsSeq=%v, uri=%q), want (path=%q, type=%d, tsSeq=%v, uri=%q)",
				tt.member, d.Path, d.MergeType, d.TsSeq, d.URI,
				tt.expectField, tt.expectMergeType, tt.expectTsSeq, tt.expectURI)
		}
	}
}

// A snapshot record is a URI, and its stop is the score.
func TestDecodeSnap(t *testing.T) {
	stop := TimeSeqID{Timestamp: 1700000100, SeqID: 500}
	uri := "oss://my-bucket/acme/users/1700000100_500.snap"
	got, err := decodeSnap(uri, stop.Score())
	if err != nil || got.StopTsSeq != stop || got.URI != uri {
		t.Fatalf("decodeSnap = %+v, %v; want stop %v and the uri as it is", got, err, stop)
	}
	for _, bad := range []string{
		"", "not-a-uri", "oss://", "oss://bucket", "oss://bucket/", "://bucket/x.snap",
		`["1700000100_500","oss://my-bucket/acme/users/1700000100_500.snap"]`, // what an earlier version stored
		"o ss://bucket/x.snap", "oss://bu cket/x.snap",
	} {
		if got, err := decodeSnap(bad, stop.Score()); err == nil {
			t.Errorf("decodeSnap(%q) = %+v, want an error", bad, got)
		}
	}
}

// TestMergeTypeNumbersAreFixed: the numbers are stored in every delta's index
// entry, so changing one would re-interpret every write already recorded.
func TestMergeTypeNumbersAreFixed(t *testing.T) {
	if MergeTypeUnknown != 0 || MergeTypeReplace != 1 || MergeTypeRFC7396 != 2 {
		t.Fatalf("merge types = %d, %d, %d; want 0, 1, 2", MergeTypeUnknown, MergeTypeReplace, MergeTypeRFC7396)
	}
}
