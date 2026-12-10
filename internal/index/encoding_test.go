package index

import "testing"

// An index entry is a URI and nothing else; its tsSeq is the score — a
// write's own in the delta log, the stop in the snapshots.
func TestDecodeEntry(t *testing.T) {
	at := TimeSeqID{Timestamp: 1700000100, SeqID: 500}
	for _, uri := range []string{
		"oss://my-bucket/acme/users/0123456789abcdef0123456789abcdef.dat",
		"oss://my-bucket/acme/users/1700000100_500.snap",
	} {
		if got, err := decodeEntry(uri, at.Score()); err != nil || got != at {
			t.Errorf("decodeEntry(%q) = %v, %v; want %v", uri, got, err, at)
		}
	}
	for _, bad := range []string{
		"", "not-a-uri", "oss://", "oss://bucket", "oss://bucket/", "://bucket/x.snap",
		"o ss://bucket/x.snap", "oss://bu cket/x.snap",
		// What earlier versions stored: a snapshot record, and a delta member
		// as cjson wrote it and as plain JSON.
		`["1700000100_500","oss://my-bucket/acme/users/1700000100_500.snap"]`,
		`[2,"\/profile","oss:\/\/my-bucket\/users\/0123456789abcdef.dat"]`,
		`[2,"/profile","oss://my-bucket/users/0123456789abcdef.dat"]`,
	} {
		if got, err := decodeEntry(bad, at.Score()); err == nil {
			t.Errorf("decodeEntry(%q) = %v, want an error", bad, got)
		}
	}
}

// TestMergeTypeNumbersAreFixed: the numbers are stored in the metadata of
// every delta object, so changing one would re-interpret every write already
// made.
func TestMergeTypeNumbersAreFixed(t *testing.T) {
	if MergeTypeReplace != 1 || MergeTypeRFC7396 != 2 {
		t.Fatalf("merge types = %d, %d; want 1, 2", MergeTypeReplace, MergeTypeRFC7396)
	}
}
