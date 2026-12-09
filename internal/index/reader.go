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

func (s SnapInfo) Score() float64 { return s.StopTsSeq.Score() }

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

// Listing is one atomic observation of a catalog: the live snapshot, the
// deltas past it, and the removal generation ("0" until the first
// RemoveDelta) that AddSnap later compares against.
type Listing struct {
	Snap      *SnapInfo
	Deltas    []DeltaInfo
	RemoveGen string
	Err       error
}

// List reads the catalog in one atomic Lua call (see listScript).
func (x *Index) List(ctx context.Context, catalog string) Listing {
	return parseListing(luaList.Run(ctx, x.rdb, x.listKeys(catalog)))
}

func (x *Index) listKeys(catalog string) []string {
	return []string{x.snapKey(catalog), x.deltaKey(catalog), x.genKey(catalog)}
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

// parseListing decodes a listScript reply. An undecodable snap value is an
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
	if raw, ok := arr[0].(string); ok { // Lua false → nil → no snap
		stop, uri, err := DecodeSnapValue(raw)
		if err != nil {
			return Listing{Err: fmt.Errorf("decode snap: %w", err)}
		}
		l.Snap = &SnapInfo{StopTsSeq: stop, URI: uri}
	}
	l.RemoveGen, _ = arr[1].(string)
	flat, _ := arr[2].([]any)
	if len(flat)%2 != 0 {
		return Listing{Err: fmt.Errorf("list: odd WITHSCORES reply length %d", len(flat))}
	}
	l.Deltas = make([]DeltaInfo, 0, len(flat)/2)
	for i := 0; i < len(flat); i += 2 {
		member, _ := flat[i].(string)
		scoreStr, _ := flat[i+1].(string)
		score, err := strconv.ParseFloat(scoreStr, 64)
		if err != nil {
			return Listing{Err: fmt.Errorf("list: invalid score %q", scoreStr)}
		}
		d, err := DecodeDeltaMember(member, score)
		if err != nil {
			return Listing{Err: fmt.Errorf("decode delta: %w", err)}
		}
		l.Deltas = append(l.Deltas, *d)
	}
	return l
}

// GetLatestSnap reads the catalog's live snapshot alone (nil if none): the
// record with the highest score.
func (x *Index) GetLatestSnap(ctx context.Context, catalog string) (*SnapInfo, error) {
	top, err := x.rdb.ZRevRange(ctx, x.snapKey(catalog), 0, 0).Result()
	if err != nil || len(top) == 0 {
		return nil, err
	}
	stop, uri, err := DecodeSnapValue(top[0])
	if err != nil {
		return nil, err
	}
	return &SnapInfo{StopTsSeq: stop, URI: uri}, nil
}

// SnapEntry is one snapshot record of a catalog, as its zset holds it.
type SnapEntry struct {
	Member string
	Score  float64
	SnapInfo
}

// Dead is one atomic observation of what a catalog no longer needs.
type Dead struct {
	Snap   *SnapInfo   // the live snapshot; nil when the catalog has none
	Cut    int64       // Unix second: the live stop's second less the window; 0 when nothing can be dead
	Deltas []DeltaInfo // one page of the entries before the cut, oldest first
	Snaps  []SnapEntry // one page of the snapshot records before the cut, oldest first
}

// NoPage, given to Dead as the place to resume from, asks for no page of
// that kind.
const NoPage = -1

// Dead reads the live snapshot and up to limit delta entries and limit
// snapshot records from before the cut, in one atomic Lua call (see
// deadScript). afterDelta and afterSnap say where each page starts: the
// score of the last entry of the previous page, 0 for the first page, NoPage
// for none.
func (x *Index) Dead(ctx context.Context, catalog string, window time.Duration, afterDelta, afterSnap float64, limit int) (Dead, error) {
	from := func(after float64) string {
		switch {
		case after < 0:
			return "+inf"
		case after == 0:
			return "-inf"
		}
		return "(" + strconv.FormatFloat(after, 'f', -1, 64)
	}
	arr, err := luaDead.Run(ctx, x.rdb, []string{x.snapKey(catalog), x.deltaKey(catalog)},
		int64(window/time.Second), from(afterDelta), from(afterSnap), limit).Slice()
	if err != nil {
		return Dead{}, fmt.Errorf("dead: %w", err)
	}
	if len(arr) != 4 {
		return Dead{}, fmt.Errorf("dead: unexpected reply %v", arr)
	}
	raw, ok := arr[0].(string)
	if !ok { // Lua false → nil → no snap
		return Dead{}, nil
	}
	stop, uri, err := DecodeSnapValue(raw)
	if err != nil {
		return Dead{}, fmt.Errorf("decode snap: %w", err)
	}
	d := Dead{Snap: &SnapInfo{StopTsSeq: stop, URI: uri}}
	d.Cut, _ = arr[1].(int64)
	if err := eachScored(arr[2], func(member string, score float64) error {
		info, err := DecodeDeltaMember(member, score)
		if err != nil {
			return fmt.Errorf("decode delta: %w", err)
		}
		d.Deltas = append(d.Deltas, *info)
		return nil
	}); err != nil {
		return Dead{}, fmt.Errorf("dead: %w", err)
	}
	if err := eachScored(arr[3], func(member string, score float64) error {
		stop, uri, err := DecodeSnapValue(member)
		if err != nil {
			return fmt.Errorf("decode snap: %w", err)
		}
		d.Snaps = append(d.Snaps, SnapEntry{Member: member, Score: score, SnapInfo: SnapInfo{StopTsSeq: stop, URI: uri}})
		return nil
	}); err != nil {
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
		tops := make([]*redis.StringSliceCmd, len(keys))
		for i, key := range keys {
			tops[i] = pipe.ZRevRange(ctx, key, 0, 0)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return err
		}
		for i, key := range keys {
			top := tops[i].Val()
			if len(top) == 0 {
				continue // deleted since the scan saw it
			}
			stop, uri, err := DecodeSnapValue(top[0])
			if err != nil {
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
