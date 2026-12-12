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

// DeltaInfo is one write of a catalog. The index holds its order and where
// its object is: TsSeq and URI. What the write does — Path, MergeType, Body —
// is in the object, and is filled in when a read fetches it.
type DeltaInfo struct {
	TsSeq TimeSeqID
	URI   string

	Path      string
	MergeType MergeType
	Body      []byte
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
	stop, err := decodeEntry(uri, at)
	if err != nil {
		return nil, err
	}
	return &SnapInfo{StopTsSeq: stop, URI: uri}, nil
}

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
	if err := eachScored(arr[2], func(uri string, score float64) error {
		tsSeq, err := decodeEntry(uri, score)
		l.Deltas = append(l.Deltas, DeltaInfo{TsSeq: tsSeq, URI: uri})
		return err
	}); err != nil {
		return Listing{Err: fmt.Errorf("list: %w", err)}
	}
	return l
}

// Dead is one atomic observation of what a catalog no longer needs: the live
// snapshot, the line, and one page of the entries from before the line.
type Dead struct {
	Snap    *SnapInfo   // the live snapshot; nil when the catalog has none
	Line    TimeSeqID   // the stop of the snapshot to cut at (see deadScript); zero when nothing can be dead
	Entries []DeadEntry // oldest first
}

// DeadEntry is one member of a catalog's delta log or of its snapshots: the
// object's URI, which is the member itself, at the write's tsSeq or the
// snapshot's stop. Score is what the next page starts after.
type DeadEntry struct {
	Score float64
	TsSeq TimeSeqID
	URI   string
}

// DeadDeltas reads the live snapshot and up to limit delta entries from
// before the line, in one atomic Lua call (see deadScript): keep is how many
// of the newest snapshots stay, window how far back from now nothing is
// dead. after is the score of the last entry of the previous page, 0 for
// the first.
func (x *Index) DeadDeltas(ctx context.Context, catalog string, keep int, window time.Duration, after float64, limit int) (Dead, error) {
	return x.dead(ctx, catalog, x.deltaKey(catalog), keep, window, after, limit)
}

// DeadSnaps is DeadDeltas for the catalog's snapshot records.
func (x *Index) DeadSnaps(ctx context.Context, catalog string, keep int, window time.Duration, after float64, limit int) (Dead, error) {
	return x.dead(ctx, catalog, x.snapKey(catalog), keep, window, after, limit)
}

func (x *Index) dead(ctx context.Context, catalog, pageKey string, keep int, window time.Duration, after float64, limit int) (Dead, error) {
	min := "-inf"
	if after > 0 {
		min = "(" + strconv.FormatFloat(after, 'f', -1, 64)
	}
	arr, err := luaDead.Run(ctx, x.rdb, []string{x.snapKey(catalog), pageKey}, keep, windowSeconds(window), min, limit).Slice()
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
	line, ok := arr[2].(string)
	if !ok {
		return d, nil // fewer snapshots than are to be kept, or none from before the window
	}
	at, err := strconv.ParseFloat(line, 64)
	if err != nil {
		return Dead{}, fmt.Errorf("dead: invalid line %q", line)
	}
	d.Line = TimeSeqIDOfScore(at)
	err = eachScored(arr[3], func(uri string, score float64) error {
		tsSeq, err := decodeEntry(uri, score)
		d.Entries = append(d.Entries, DeadEntry{Score: score, TsSeq: tsSeq, URI: uri})
		return err
	})
	if err != nil {
		return Dead{}, fmt.Errorf("dead: %w", err)
	}
	return d, nil
}

// windowSeconds is the window as the script takes it. A tsSeq's time is a
// whole second, so the window is too; a fraction rounds up, never down: the
// window kept is at least the one asked for.
func windowSeconds(window time.Duration) int64 {
	seconds := int64(window / time.Second)
	if window%time.Second > 0 {
		seconds++
	}
	return seconds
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

// TrimDeltas removes the entries of these objects from the catalog's delta
// log and returns how many were there. Only what Dead returned may be given,
// after the object is deleted: an entry names its object and nothing else,
// so one whose object is gone has nothing left to say.
func (x *Index) TrimDeltas(ctx context.Context, catalog string, uris []string) (int64, error) {
	return x.trim(ctx, x.deltaKey(catalog), uris)
}

// TrimSnaps is TrimDeltas for the catalog's snapshot records. The live
// snapshot is never among what Dead returned.
func (x *Index) TrimSnaps(ctx context.Context, catalog string, uris []string) (int64, error) {
	return x.trim(ctx, x.snapKey(catalog), uris)
}

func (x *Index) trim(ctx context.Context, key string, uris []string) (int64, error) {
	if len(uris) == 0 {
		return 0, nil
	}
	args := make([]any, len(uris))
	for i, u := range uris {
		args[i] = u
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
			if err := ctx.Err(); err != nil {
				return err // not one call of fn more, where each would only fail
			}
			uri, _ := top[0].Member.(string)
			stop, err := decodeEntry(uri, top[0].Score)
			if err != nil {
				// Known and accepted: a record that is not a URI is passed
				// over. The walk is for maintenance, and one bad record must
				// not end it for every catalog after it; a List of that
				// catalog says what is wrong with it.
				continue
			}
			if !fn(strings.TrimPrefix(key, prefix), SnapInfo{StopTsSeq: stop, URI: uri}) {
				return nil
			}
		}
		if next == 0 {
			return nil
		}
		cursor = next
	}
}
