package index

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// SnapInfo records that a catalog has been snapshotted up to StopTsSeq; the
// snapshot object lives at URI (provider://bucket/path).
type SnapInfo struct {
	StopTsSeq TimeSeqID
	URI       string
}

// DeltaInfo is one decoded entry of the catalog's delta log.
type DeltaInfo struct {
	Member    string
	Score     float64
	TsSeq     TimeSeqID
	MergeType MergeType
	Path      string
	URI       string
	Body      []byte // populated lazily by readers
}

// Listing is one atomic observation of a catalog: the live snapshot and the
// deltas past it.
type Listing struct {
	Snap   *SnapInfo
	Deltas []DeltaInfo
	Err    error
}

// List reads the catalog in one atomic Lua call (see listScript).
func (x *Index) List(ctx context.Context, catalog string) Listing {
	return parseListing(luaList.Run(ctx, x.rdb, x.listKeys(catalog)))
}

func (x *Index) listKeys(catalog string) []string {
	return []string{x.snapKey(catalog), x.deltaKey(catalog)}
}

// BatchList runs listScript for many catalogs in one pipelined round-trip.
// Each catalog's observation is atomic on the server; no cross-catalog
// consistency is promised. Pipelined commands cannot fall back to EVAL on a
// cold script cache the way Script.Run does, so catalogs that hit NOSCRIPT
// are re-run with the full body.
func (x *Index) BatchList(ctx context.Context, catalogs []string) map[string]Listing {
	cmds := make(map[string]*redis.Cmd, len(catalogs))
	pipe := x.rdb.Pipeline()
	for _, c := range catalogs {
		cmds[c] = luaList.EvalSha(ctx, pipe, x.listKeys(c))
	}
	_, _ = pipe.Exec(ctx)

	retry := x.rdb.Pipeline()
	for c, cmd := range cmds {
		if redis.HasErrorPrefix(cmd.Err(), "NOSCRIPT") {
			cmds[c] = luaList.Eval(ctx, retry, x.listKeys(c))
		}
	}
	_, _ = retry.Exec(ctx)

	out := make(map[string]Listing, len(catalogs))
	for c, cmd := range cmds {
		out[c] = parseListing(cmd)
	}
	return out
}

// replySnap decodes the live snapshot of a script reply: its member and its
// score, both nil (Lua false) when the catalog has none.
func replySnap(member, score any) (*SnapInfo, error) {
	uri, ok := member.(string)
	if !ok {
		return nil, nil
	}
	scoreStr, _ := score.(string)
	at, err := strconv.ParseFloat(scoreStr, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid snap score %q", scoreStr)
	}
	snap, err := decodeSnap(uri, at)
	if err != nil {
		return nil, err
	}
	return &snap, nil
}

// parseListing decodes a listScript reply. An undecodable snap record is an
// error, not a silent nil: the read path must not replay the whole log as if
// no snapshot existed (the log may have been trimmed up to that snapshot).
func parseListing(cmd *redis.Cmd) Listing {
	arr, err := cmd.Slice()
	if err != nil {
		return Listing{Err: fmt.Errorf("list: %w", err)}
	}
	if len(arr) != 3 {
		return Listing{Err: fmt.Errorf("list: unexpected reply %v", arr)}
	}
	var l Listing
	if l.Snap, err = replySnap(arr[0], arr[1]); err != nil {
		return Listing{Err: fmt.Errorf("list: %w", err)}
	}
	if err := eachScored(arr[2], func(member string, score float64) error {
		d, err := DecodeDeltaMember(member, score)
		if err != nil {
			return fmt.Errorf("decode delta: %w", err)
		}
		l.Deltas = append(l.Deltas, *d)
		return nil
	}); err != nil {
		return Listing{Err: fmt.Errorf("list: %w", err)}
	}
	return l
}

// Dead is one atomic observation of what a catalog no longer needs: the live
// snapshot, the cut, and one page of the entries from before the cut.
type Dead struct {
	Snap    *SnapInfo   // the live snapshot; nil when the catalog has none
	Cut     int64       // Unix second (see deadScript); 0 when nothing can be dead
	Entries []DeadEntry // oldest first
}

// DeadEntry is one member of a catalog's delta log or of its snapshots, as
// the zset holds it: Member and Score are what a Trim and the next page
// need, TsSeq is the write's tsSeq or the snapshot's stop, URI the object.
type DeadEntry struct {
	Member string
	Score  float64
	TsSeq  TimeSeqID
	URI    string
}

// DeadDeltas reads the live snapshot and up to limit delta entries from
// before the cut, in one atomic Lua call (see deadScript): keep is how many
// of the newest snapshots stay, window how far back from now nothing is
// dead. after is the score of the last entry of the previous page, 0 for
// the first.
func (x *Index) DeadDeltas(ctx context.Context, catalog string, keep int, window time.Duration, after float64, limit int) (Dead, error) {
	return x.dead(ctx, catalog, x.deltaKey(catalog), keep, window, after, limit, func(member string, score float64) (TimeSeqID, string, error) {
		d, err := DecodeDeltaMember(member, score)
		if err != nil {
			return TimeSeqID{}, "", fmt.Errorf("decode delta: %w", err)
		}
		return d.TsSeq, d.URI, nil
	})
}

// DeadSnaps is DeadDeltas for the catalog's snapshot records.
func (x *Index) DeadSnaps(ctx context.Context, catalog string, keep int, window time.Duration, after float64, limit int) (Dead, error) {
	return x.dead(ctx, catalog, x.snapKey(catalog), keep, window, after, limit, func(member string, score float64) (TimeSeqID, string, error) {
		snap, err := decodeSnap(member, score)
		return snap.StopTsSeq, snap.URI, err
	})
}

func (x *Index) dead(ctx context.Context, catalog, pageKey string, keep int, window time.Duration, after float64, limit int,
	decode func(member string, score float64) (TimeSeqID, string, error)) (Dead, error) {
	min := "-inf"
	if after > 0 {
		min = "(" + strconv.FormatFloat(after, 'f', -1, 64)
	}
	arr, err := luaDead.Run(ctx, x.rdb, []string{x.snapKey(catalog), pageKey}, keep, int64(window/time.Second), min, limit).Slice()
	if err != nil {
		return Dead{}, fmt.Errorf("dead: %w", err)
	}
	if len(arr) != 4 {
		return Dead{}, fmt.Errorf("dead: unexpected reply %v", arr)
	}
	var d Dead
	if d.Snap, err = replySnap(arr[0], arr[1]); err != nil {
		return Dead{}, fmt.Errorf("dead: %w", err)
	}
	if d.Snap == nil {
		return Dead{}, nil
	}
	d.Cut, _ = arr[2].(int64)
	err = eachScored(arr[3], func(member string, score float64) error {
		tsSeq, uri, err := decode(member, score)
		d.Entries = append(d.Entries, DeadEntry{Member: member, Score: score, TsSeq: tsSeq, URI: uri})
		return err
	})
	if err != nil {
		return Dead{}, fmt.Errorf("dead: %w", err)
	}
	return d, nil
}

// eachScored walks a WITHSCORES reply: member, score, member, score, ...
func eachScored(reply any, fn func(member string, score float64) error) error {
	flat, _ := reply.([]any)
	if len(flat)%2 != 0 {
		return fmt.Errorf("odd WITHSCORES reply length %d", len(flat))
	}
	for i := 0; i < len(flat); i += 2 {
		member, _ := flat[i].(string)
		scoreStr, _ := flat[i+1].(string)
		score, err := strconv.ParseFloat(scoreStr, 64)
		if err != nil {
			return fmt.Errorf("invalid score %q", scoreStr)
		}
		if err := fn(member, score); err != nil {
			return err
		}
	}
	return nil
}

// TrimDeltas removes exactly these entries from the catalog's delta log and
// returns how many were there. Only entries that Dead returned may be given:
// a member holds the tsSeq and the URI of one write, so it can never be the
// entry of another, and an entry that was dead stays dead.
func (x *Index) TrimDeltas(ctx context.Context, catalog string, members []string) (int64, error) {
	return x.trim(ctx, x.deltaKey(catalog), members)
}

// TrimSnaps removes exactly these records from the catalog's snapshots and
// returns how many were there. Only records that Dead returned may be given:
// the live snapshot is never among them, and a snapshot that was dead stays
// dead.
func (x *Index) TrimSnaps(ctx context.Context, catalog string, members []string) (int64, error) {
	return x.trim(ctx, x.snapKey(catalog), members)
}

func (x *Index) trim(ctx context.Context, key string, members []string) (int64, error) {
	if len(members) == 0 {
		return 0, nil
	}
	args := make([]any, len(members))
	for i, m := range members {
		args[i] = m
	}
	return x.rdb.ZRem(ctx, key, args...).Result()
}

// globEscaper makes a literal of a string for a SCAN MATCH pattern.
var globEscaper = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`, `]`, `\]`)

// IterateSnaps yields every catalog's live snapshot to fn and stops when fn
// returns false. No key lists the catalogs, so it finds them by walking the
// Redis keyspace with SCAN, 1000 keys per server call: nothing stalls Redis,
// and the whole walk costs in proportion to every key of the database, not
// to the catalogs. While Redis rehashes, SCAN can return a key twice, and
// then so is its catalog. Undecodable values are skipped.
func (x *Index) IterateSnaps(ctx context.Context, fn func(catalog string, snap SnapInfo) bool) error {
	prefix := x.snapKeyPrefix()
	var cursor uint64
	for {
		keys, next, err := x.rdb.Scan(ctx, cursor, globEscaper.Replace(prefix)+"*", 1000).Result()
		if err != nil {
			return err
		}
		pipe := x.rdb.Pipeline()
		tops := make([]*redis.ZSliceCmd, len(keys))
		for i, key := range keys {
			tops[i] = pipe.ZRevRangeWithScores(ctx, key, 0, 0)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return err
		}
		for i, key := range keys {
			top := tops[i].Val()
			if len(top) == 0 {
				continue // deleted since the scan saw it
			}
			uri, _ := top[0].Member.(string)
			snap, err := decodeSnap(uri, top[0].Score)
			if err != nil {
				continue
			}
			if !fn(strings.TrimPrefix(key, prefix), snap) {
				return nil
			}
		}
		if next == 0 {
			return nil
		}
		cursor = next
	}
}
