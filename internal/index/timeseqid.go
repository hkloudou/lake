package index

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// TimeSeqID is a (Unix-second timestamp, intra-second seqid) pair. The
// pair is encoded as a Redis ZSet score
// (timestamp + seqid/1e6, 6-decimal precision).
type TimeSeqID struct {
	Timestamp int64 // Unix seconds
	SeqID     int64 // 1..999999 within that second; 0 only inside the sentinel "0_0"
}

// Score returns the float used as Redis ZADD score.
// Example: ts=1700000000, seqid=123 → 1700000000.000123.
//
// This is the single Go mirror of the score the notify Lua computes
// server-side (notifyScript in script.go: ts + seq/1e6). The zset is ordered
// by the Lua-computed score and the read path recomputes it here, so the two
// MUST stay bit-identical — DecodeDeltaMember rejects any mismatch, and
// TestNotifyMemberConsistency_Redis pins the agreement against a live Redis.
func (t TimeSeqID) Score() float64 {
	return float64(t.Timestamp) + float64(t.SeqID)/1000000.0
}

// TimeSeqIDOfScore is the inverse of Score: the pair a score stands for.
// Within MaxTimestamp two neighbouring seqids are more than one float64 step
// apart, so the nearest seqid to the score's fraction is the one it was
// made from.
func TimeSeqIDOfScore(score float64) TimeSeqID {
	ts := int64(score)
	return TimeSeqID{Timestamp: ts, SeqID: int64(math.Round((score - float64(ts)) * 1000000))}
}

// String renders as "{timestamp}_{seqid}", the on-disk filename form.
func (t TimeSeqID) String() string {
	return fmt.Sprintf("%d_%d", t.Timestamp, t.SeqID)
}

// MaxTimestamp is the largest Unix-second timestamp the score encoding can
// carry without losing seqid distinctness: 2^33-1 (~year 2242). From 2^33
// upward a float64's ULP exceeds 1e-6, so adjacent seqids within a second
// would collapse to the SAME double — deltas could share a score with each
// other (merge order degrades to member-lexicographic) or with the snap stop
// (listScript's exclusive-min range would then hide them from every read).
// The bound must stay mirrored in tsSeqLua (encoding.go) and the
// notify allocator (notifyScript in script.go).
const MaxTimestamp = 1<<33 - 1 // 8589934591

// ParseTimeSeqID parses "{timestamp}_{seqid}".
//
// Rules: timestamp ∈ [0, MaxTimestamp]; seqid ∈ [1, 999999]; no leading
// zeros (except the literal sentinel "0_0", which represents "no prior
// snap"); no negatives, no scientific notation.
func ParseTimeSeqID(s string) (TimeSeqID, error) {
	if s == "0_0" {
		return TimeSeqID{}, nil
	}
	tsPart, seqPart, ok := strings.Cut(s, "_")
	if !ok {
		return TimeSeqID{}, fmt.Errorf("invalid TimeSeqID %q (want timestamp_seqid)", s)
	}
	ts, err := parseTsSeqPart(tsPart, "timestamp")
	if err != nil {
		return TimeSeqID{}, err
	}
	if ts > MaxTimestamp {
		return TimeSeqID{}, fmt.Errorf("invalid timestamp: %d (must be ≤ %d)", ts, int64(MaxTimestamp))
	}
	seq, err := parseTsSeqPart(seqPart, "seqid")
	if err != nil {
		return TimeSeqID{}, err
	}
	if seq < 1 || seq > 999999 || len(seqPart) > 6 {
		return TimeSeqID{}, fmt.Errorf("invalid seqid: %s (must be 1..999999, ≤6 digits)", seqPart)
	}
	return TimeSeqID{Timestamp: ts, SeqID: seq}, nil
}

func parseTsSeqPart(s, label string) (int64, error) {
	if s == "" || strings.HasPrefix(s, "-") || strings.HasPrefix(s, "0") || strings.ContainsAny(s, "eE") {
		return 0, fmt.Errorf("invalid %s: %q (no leading zero / negative / scientific)", label, s)
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %s", label, s)
	}
	return v, nil
}
