package index

import (
	"testing"
)

// TestParseTimeSeqID: the text String renders, within the range a write can
// have, and nothing else. No other spelling of a number may name an entry:
// RemoveDelta deletes by what this returns.
func TestParseTimeSeqID(t *testing.T) {
	for in, want := range map[string]TimeSeqID{
		"1700000000_1":      {1700000000, 1},
		"1700000000_123":    {1700000000, 123},
		"1700000000_999999": {1700000000, 999999},
		"8589934591_999999": {MaxTimestamp, 999999}, // the last second a score can carry
	} {
		got, err := ParseTimeSeqID(in)
		if err != nil || got != want || got.String() != in {
			t.Errorf("ParseTimeSeqID(%q) = %v, %v; want %v, and the same text back", in, got, err, want)
		}
	}
	for _, bad := range []string{
		"", "invalid", "1700000000", "1700000000_", "_123", "abc_123", "1700000000_abc", "1700000000_1_1",
		"1700000000.000123",   // a score, not a tsSeq
		"1700000000_0", "0_0", // no write has seq 0
		"1700000000_01", "1700000000_001", "01700000000_123", "001700000000_123", // leading zeros
		"1700000000_1000000", "1700000000_1234567", "1700000000_12345678", "1700000000_9999999", // past the seq range
		"8589934592_1", "99999999999_1", // past MaxTimestamp, where neighbouring seqs would share a score
		"-1_1", "1700000000_-1", "+1700000000_1", // signs
		"1.7e9_123", "1.7E9_123", "1700000000_1e2", // exponents
		" 1700000000_1", "1700000000_1 ", // spaces
	} {
		if got, err := ParseTimeSeqID(bad); err == nil {
			t.Errorf("ParseTimeSeqID(%q) = %v, want an error", bad, got)
		}
	}
}

// TestTimeSeqIDOfScore: a snapshot record keeps its stop only as a score, so
// the way back from a score must give the exact pair for every seq — also in
// the last second the encoding allows, where two neighbouring scores are
// barely more than one float64 step apart.
func TestTimeSeqIDOfScore(t *testing.T) {
	for _, ts := range []int64{1, 1700000000, 1<<32 - 1, 1 << 32, MaxTimestamp - 1, MaxTimestamp} {
		for seq := int64(1); seq <= 999999; seq++ {
			id := TimeSeqID{Timestamp: ts, SeqID: seq}
			if got := TimeSeqIDOfScore(id.Score()); got != id {
				t.Fatalf("TimeSeqIDOfScore(%v.Score()) = %v", id, got)
			}
		}
	}
	if got := TimeSeqIDOfScore(0); got != (TimeSeqID{}) {
		t.Errorf("TimeSeqIDOfScore(0) = %v, want the zero tsSeq", got)
	}
}
