package index

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// SnapInfo 记录一个 catalog 已经做了截至 StopTsSeq 的快照；快照对象位于
// URI（provider://bucket/path）。
type SnapInfo struct {
	StopTsSeq TimeSeqID
	URI       string
}

// DeltaInfo 是 catalog 的一次写入。索引保存它的顺序和它的对象在哪里：
// TsSeq 和 URI。这次写入做什么——Path、MergeType、Body——在对象里，由读取
// 获取对象时填入。
type DeltaInfo struct {
	TsSeq TimeSeqID
	URI   string

	Path      string
	MergeType MergeType
	Body      []byte
}

// Listing 是对一个 catalog 的一次原子观察：当前快照和它之后的 delta。
type Listing struct {
	Snap   *SnapInfo
	Deltas []DeltaInfo
	Err    error
}

// List 在一次原子的 Lua 调用里读取 catalog（见 listScript）。
func (x *Index) List(ctx context.Context, catalog string) Listing {
	return parseListing(luaList.Run(ctx, x.rdb, x.listKeys(catalog)))
}

func (x *Index) listKeys(catalog string) []string {
	return []string{x.snapKey(catalog), x.deltaKey(catalog)}
}

// BatchList 在一次 pipeline 往返里为多个 catalog 运行 listScript。每个
// catalog 的观察在服务器上是原子的；不承诺跨 catalog 的一致性。pipeline 里的
// 命令不能像 Script.Run 那样在脚本缓存是冷的时回退到 EVAL，所以遇到
// NOSCRIPT 的 catalog 会带上完整的脚本体重新运行。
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

// replySnap 解码脚本回复里的当前快照：它的 member 和它的 score，catalog
// 没有快照时两者都是 nil（Lua 的 false）。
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

// Dead 是对一个 catalog 不再需要的东西的一次原子观察：当前快照、切割线，
// 以及切割线之前的条目中的一页。
type Dead struct {
	Snap    *SnapInfo   // 当前快照；catalog 没有快照时为 nil
	Line    TimeSeqID   // 要在其上切割的那个快照的截止点（见 deadScript）；没有东西可能已失效时为零值
	Entries []DeadEntry // 最旧的在前
}

// DeadEntry 是 catalog 的 delta 日志或它的快照里的一个 member：对象的
// URI，也就是 member 本身，位于这次写入的 tsSeq 或这个快照的截止点上。
// 下一页从 Score 之后开始。
type DeadEntry struct {
	Score float64
	TsSeq TimeSeqID
	URI   string
}

// DeadDeltas 在一次原子的 Lua 调用里（见 deadScript）读取当前快照和切割线
// 之前至多 limit 个 delta 条目：keep 是最新的快照留下多少个，window 是从
// 现在往回多远之内没有任何东西已失效。after 是上一页最后一个条目的
// score，第一页为 0。
func (x *Index) DeadDeltas(ctx context.Context, catalog string, keep int, window time.Duration, after float64, limit int) (Dead, error) {
	return x.dead(ctx, catalog, x.deltaKey(catalog), keep, window, after, limit)
}

// DeadSnaps 是针对 catalog 快照记录的 DeadDeltas。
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
		return d, nil // 快照比要保留的少，或者没有一个早于窗口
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

// windowSeconds 是脚本所接受形式的窗口。tsSeq 的时间是整秒，所以窗口也是
// 整秒；不足一秒的部分向上取整，绝不向下：保留的窗口至少是所要求的那么长。
func windowSeconds(window time.Duration) int64 {
	seconds := int64(window / time.Second)
	if window%time.Second > 0 {
		seconds++
	}
	return seconds
}

// eachScored 遍历一个 WITHSCORES 回复：member, score, member, score, ...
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

// TrimDeltas 从 catalog 的 delta 日志里移除这些对象的条目，并返回其中原本
// 在日志里的有多少个。只能传入 Dead 返回过的东西，而且要在对象被删除之后：
// 一个条目只指明它的对象，别无其他，所以对象已经不在的条目就再没有什么
// 可说的了。
func (x *Index) TrimDeltas(ctx context.Context, catalog string, uris []string) (int64, error) {
	return x.trim(ctx, x.deltaKey(catalog), uris)
}

// TrimSnaps 是针对 catalog 快照记录的 TrimDeltas。当前快照永远不在 Dead
// 返回的东西之中。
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

// globEscaper 把一个字符串变成 SCAN MATCH 模式里的字面量。
var globEscaper = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`, `]`, `\]`)

// IterateSnaps 把每个 catalog 的当前快照交给 fn，fn 返回 false 时停止。
// 没有哪个键列出所有 catalog，所以它用 SCAN 遍历 Redis 的键空间来找到
// 它们，每次服务器调用 1000 个键：没有哪一步会卡住 Redis，而整次遍历的
// 开销与数据库里的全部键成正比，不是与 catalog 的数量成正比。Redis 做
// rehash 期间，SCAN 可能把一个键返回两次，它的 catalog 也就会被交出两次。
// 无法解码的值会被跳过。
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
				continue // SCAN 看到它之后被删除了
			}
			if err := ctx.Err(); err != nil {
				return err // 不再多调用 fn 一次，这里的每次调用都只会失败
			}
			uri, _ := top[0].Member.(string)
			stop, err := decodeEntry(uri, top[0].Score)
			if err != nil {
				// 已知并接受：不是 URI 的记录会被略过。这次遍历是为维护而
				// 做的，一条坏记录不能让它之后的每个 catalog 都遍历不到；
				// 对那个 catalog 做一次 List 会说明它哪里出了问题。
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
