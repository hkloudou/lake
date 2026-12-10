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
	SeqID     int64 // 1..999999 within that second; 0 only in the zero value, "no write"
}

// Score returns the float used as Redis ZADD score.
// Example: ts=1700000000, seqid=123 → 1700000000.000123.
//
// It is the Go mirror of the score notifyScript computes (ts + seq/1e6).
// The two MUST stay bit-identical: a snapshot is recorded and a delta is
// removed at the score computed here. TestNotifyMemberConsistency_Redis pins
// the agreement against a live Redis.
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
// The bound must stay mirrored in the notify allocator (notifyScript in
// script.go).
const MaxTimestamp = 1<<33 - 1 // 8589934591

// ParseTimeSeqID parses "{timestamp}_{seqid}" — exactly the text String
// renders for a tsSeq a write can have: timestamp 1..MaxTimestamp, seqid
// 1..999999. Anything else is an error, so no other spelling of a number
// (a leading zero, a sign, an exponent) can name an entry.
func ParseTimeSeqID(s string) (TimeSeqID, error) {
	tsPart, seqPart, _ := strings.Cut(s, "_")
	ts, _ := strconv.ParseInt(tsPart, 10, 64)
	seq, _ := strconv.ParseInt(seqPart, 10, 64)
	t := TimeSeqID{Timestamp: ts, SeqID: seq}
	if t.String() != s || ts < 1 || ts > MaxTimestamp || seq < 1 || seq > 999999 {
		return TimeSeqID{}, fmt.Errorf("invalid tsSeq %q (want {timestamp}_{seqid}: timestamp 1..%d, seqid 1..999999)", s, int64(MaxTimestamp))
	}
	return t, nil
}
