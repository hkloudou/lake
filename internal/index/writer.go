package index

import (
	"context"
	"fmt"
	"strconv"
)

// Notify commits an already-uploaded delta: it allocates a TimeSeqID and
// appends the entry (see notifyScript). A repeat call for the same write —
// the same merge type, path and uri — returns the tsSeq the first call
// committed, for as long as that entry is in the log.
func (x *Index) Notify(ctx context.Context, catalog, fieldPath string, mergeType MergeType, uri string) (TimeSeqID, error) {
	res, err := luaNotify.Run(ctx, x.rdb,
		[]string{x.deltaKey(catalog), x.snapKey(catalog), x.allocKey(catalog)},
		fieldPath, int(mergeType), uri,
	).Slice()
	if err != nil {
		return TimeSeqID{}, fmt.Errorf("notify: %w", err)
	}
	if len(res) != 2 {
		return TimeSeqID{}, fmt.Errorf("notify: unexpected reply %v", res)
	}
	ts, ok1 := res[0].(int64)
	seq, ok2 := res[1].(int64)
	if !ok1 || !ok2 {
		return TimeSeqID{}, fmt.Errorf("notify: unexpected reply %v", res)
	}
	return TimeSeqID{Timestamp: ts, SeqID: seq}, nil
}

// AddSnap records a snapshot of the catalog: its uri, scored by its stop —
// only while the delta it stops at is still in the catalog's log (see
// addSnapScript). The record with the highest score is the live snapshot, so
// one with an older stop is recorded and never read. A refusal is a silent
// no-op, and the snapshot object just written is then named nowhere.
func (x *Index) AddSnap(ctx context.Context, catalog string, stop TimeSeqID, uri string) error {
	return luaAddSnap.Run(ctx, x.rdb, []string{x.snapKey(catalog), x.deltaKey(catalog)}, uri, scoreArg(stop)).Err()
}

// scoreArg is a tsSeq's score as a Redis argument: the shortest text that
// reads back as the same double.
func scoreArg(t TimeSeqID) string {
	return strconv.FormatFloat(t.Score(), 'f', -1, 64)
}

// RemoveDelta deletes the delta entry with the given tsSeq: the one entry at
// its score, since no two writes of a catalog share a tsSeq. The body object
// in storage is untouched. Returns whether an entry was removed.
func (x *Index) RemoveDelta(ctx context.Context, catalog string, tsSeq TimeSeqID) (bool, error) {
	at := scoreArg(tsSeq)
	n, err := x.rdb.ZRemRangeByScore(ctx, x.deltaKey(catalog), at, at).Result()
	if err != nil {
		return false, fmt.Errorf("remove delta: %w", err)
	}
	return n > 0, nil
}

// DeleteCatalog removes the catalog's delta log and snapshot records in one
// step. Objects in storage are untouched. The tsSeq allocator stays and runs
// out by its own TTL: while it is there, a catalog written again gets
// tsSeqs later than any it had before, so a snapshot or a cached value of
// the deleted catalog can never be taken for one of the new. Returns whether
// the catalog had any index state.
func (x *Index) DeleteCatalog(ctx context.Context, catalog string) (bool, error) {
	n, err := x.rdb.Del(ctx, x.snapKey(catalog), x.deltaKey(catalog)).Result()
	if err != nil {
		return false, fmt.Errorf("delete catalog: %w", err)
	}
	return n > 0, nil
}
