package lake

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/storage"
	"github.com/hkloudou/lake/v3/storage/mem"
	"github.com/redis/go-redis/v9"
)

// history 在选定的时间点上构造一个 catalog 的过去，这是真实写入做不到的：
// 每次真实写入都打上“现在”的时间戳。body 放进 store，条目放进索引，
// 位置正是 WriteNotify 和一次快照保存会把它们放到的地方。
type history struct {
	t     *testing.T
	c     *Client
	store *mem.Store
	now   int64
	n     int
}

func newHistory(t *testing.T, c *Client, store *mem.Store) *history {
	return &history{t: t, c: c, store: store, now: time.Now().Unix()}
}

// delta 把 `{"k<n>":<n>}` 作为合并补丁提交到 catalog 的根，时间在现在之前
// `ago`，并返回它的 URI。
func (h *history) delta(catalog, bucket string, ago time.Duration) string {
	h.t.Helper()
	h.n++
	ctx := context.Background()
	id := TimeSeqID{Timestamp: h.now - int64(ago/time.Second), SeqID: int64(h.n)}
	path := objkey.DeltaPath(catalog, fmt.Sprintf("%032x", h.n))
	if err := putDelta(h.store, bucket, path, "/", MergeTypeRFC7396, fmt.Sprintf(`{"k%d":%d}`, h.n, h.n)); err != nil {
		h.t.Fatal(err)
	}
	uri := objkey.BuildURI("mem", bucket, path)
	if err := redisOf(h.c).ZAdd(ctx, keyOf(h.c, ":d:"+catalog), redis.Z{Score: id.Score(), Member: uri}).Err(); err != nil {
		h.t.Fatal(err)
	}
	return uri
}

// snap 存入一个内容为 doc 的快照对象，它的截止点在现在之前 `ago`，并返回
// 它的 URI。record 为 true 时还把它放进索引，位置就是一次保存记录它的
// 地方；已记录的快照里截止点最晚的那个就是当前快照。
func (h *history) snap(catalog string, ago time.Duration, seq int64, doc string, record bool) string {
	h.t.Helper()
	ctx := context.Background()
	stop := TimeSeqID{Timestamp: h.now - int64(ago/time.Second), SeqID: seq}
	path := objkey.SnapPath(catalog, stop.String())
	if err := h.store.Bucket("snaps").Put(ctx, path, []byte(doc)); err != nil {
		h.t.Fatal(err)
	}
	uri := objkey.BuildURI("mem", "snaps", path)
	if record {
		if err := redisOf(h.c).ZAdd(ctx, keyOf(h.c, ":s:"+catalog), redis.Z{Score: stop.Score(), Member: uri}).Err(); err != nil {
			h.t.Fatal(err)
		}
	}
	return uri
}

// at 是一个预置在现在之前 `ago`、带有该 seq 的条目的 tsSeq。
func (h *history) at(ago time.Duration, seq int64) TimeSeqID {
	return TimeSeqID{Timestamp: h.now - int64(ago/time.Second), SeqID: seq}
}

func exists(store *mem.Store, uri string) bool {
	_, bucket, path, _ := objkey.ParseURI(uri)
	_, err := store.Bucket(bucket).Get(context.Background(), path)
	return err == nil
}

// snapshots 返回该 catalog 的快照记录的 URI，最旧的在前。
func snapshots(t *testing.T, c *Client, catalog string) []string {
	t.Helper()
	uris, err := redisOf(c).ZRange(context.Background(), keyOf(c, ":s:"+catalog), 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	return uris
}

// indexed 返回该 catalog 的 delta 条目的 URI，最旧的在前。
func indexed(t *testing.T, c *Client, catalog string) []string {
	t.Helper()
	uris, err := redisOf(c).ZRange(context.Background(), keyOf(c, ":d:"+catalog), 0, -1).Result()
	if err != nil {
		t.Fatal(err)
	}
	return uris
}

const day = 24 * time.Hour

// TestCollect 是这条规则的端到端测试，保留两个快照和一天。切割线是这一天
// 之前最新的快照：在它之前的东西先被列出、再被删除——对象和索引条目——
// 别的一概不删：不删这个快照，也不删它截止于的那个 delta；不删它之后
// 已被吸收的 delta 或已被取代的快照；不删最新快照之后的写入；不删下一级
// catalog 的任何东西；也不删索引里没有记录的文件。
func TestCollect(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	const catalog = "acme/.common/orders"
	keep := Keep{Snaps: 2, Window: day}

	dead := h.delta(catalog, "data", 3*day)
	atLine := h.delta(catalog, "data2", 2*day) // 第二个 bucket：每个条目各自写明自己的 bucket
	recent := h.delta(catalog, "data", 20*time.Hour)
	newest := h.delta(catalog, "data", 10*time.Hour)
	// 记录的顺序是乱的，迟到的保存就是这样：截止点最晚的那个是当前快照。
	live := h.snap(catalog, 10*time.Hour, 4, `{"k1":1,"k2":2,"k3":3,"k4":4}`, true)
	lineSnap := h.snap(catalog, 2*day, 2, `{"k1":1,"k2":2}`, true)
	deadSnap := h.snap(catalog, 3*day, 1, `{"k1":1}`, true)
	recentSnap := h.snap(catalog, 20*time.Hour, 3, `{"k1":1,"k2":2,"k3":3}`, true)
	// 没有记录的旧文件：Collect 依据的是索引，不是 bucket。
	strayOld := h.snap(catalog, 4*day, 9, `{}`, false)
	strayBody := objkey.BuildURI("mem", "data", objkey.DeltaPath(catalog, "ffffffffffffffffffffffffffffffff"))
	if err := store.Bucket("data").Put(ctx, objkey.DeltaPath(catalog, "ffffffffffffffffffffffffffffffff"), []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	after := writeDelta(t, c, store, catalog, "/", MergeTypeRFC7396, `{"fresh":true}`).URI

	// 下一级：旧到在那里已经算已失效的，但不属于这个 catalog。
	nestedDelta := h.delta(catalog+"/items", "data", 5*day)
	nestedSnap := h.snap(catalog+"/items", 5*day, 5, `{"k5":5}`, true)

	const want = `{"k1":1,"k2":2,"k3":3,"k4":4,"fresh":true}`
	read := func() string {
		t.Helper()
		got, err := ReadString(ctx, c.List(ctx, catalog))
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		return got
	}
	if got := read(); got != want {
		t.Fatalf("before: read = %s, want %s", got, want)
	}
	// 这次读取保存了一个新快照，它截止于刚才那次新写入。它和预置在十小时前
	// 的那个，现在是最新的两个。
	waitFor(func() bool { s, _ := liveSnap(ctx, c, catalog); return s != nil && s.URI != live })
	newLive, _ := liveSnap(ctx, c, catalog)

	list, err := c.Collectable(ctx, catalog, keep)
	if err != nil {
		t.Fatal(err)
	}
	// 最新的两个快照都在这一天之内，二十小时前的那个也是。这一天之前最新的
	// 快照截止于两天前：那就是切割线，精确到 tsSeq。
	if list.Snap == nil || list.Snap.URI != newLive.URI || list.Line != h.at(2*day, 2) {
		t.Fatalf("Collectable = %+v, want the live snapshot %s and the line at the snapshot of two days back", list, newLive.URI)
	}
	var deltas, snaps []string
	for _, d := range list.Deltas {
		deltas = append(deltas, d.URI)
	}
	for _, s := range list.Snaps {
		snaps = append(snaps, s.URI)
	}
	if !slices.Equal(deltas, []string{dead}) || !slices.Equal(snaps, []string{deadSnap}) {
		t.Fatalf("listed deltas %v and snaps %v;\nwant deltas %v and snaps %v", deltas, snaps, []string{dead}, []string{deadSnap})
	}
	if !exists(store, dead) || !exists(store, deadSnap) || len(indexed(t, c, catalog)) != 5 || len(snapshots(t, c, catalog)) != 5 {
		t.Fatal("Collectable deleted something")
	}

	var events []map[string]any
	c.Use(func(cat, event string, attrs map[string]any) {
		if event == "Collect" && cat == catalog {
			events = append(events, attrs)
		}
	})
	res, err := c.Collect(ctx, catalog, keep)
	if err != nil || res != (Collected{Deltas: 1, Snaps: 1}) {
		t.Fatalf("Collect = %+v, %v; want 1 delta and 1 snapshot", res, err)
	}
	if len(events) != 1 || events[0]["deltas"] != 1 || events[0]["snaps"] != 1 || events[0]["failed"] != 0 {
		t.Errorf("Collect events = %v", events)
	}
	for _, uri := range []string{dead, deadSnap} {
		if exists(store, uri) {
			t.Errorf("%s is still in storage", uri)
		}
	}
	for _, uri := range []string{atLine, lineSnap, recent, newest, recentSnap, live, newLive.URI, after, nestedDelta, nestedSnap, strayOld, strayBody} {
		if !exists(store, uri) {
			t.Errorf("%s was deleted", uri)
		}
	}
	if got, want := indexed(t, c, catalog), []string{atLine, recent, newest, after}; !slices.Equal(got, want) {
		t.Errorf("index after Collect = %v, want %v", got, want)
	}
	if got, want := snapshots(t, c, catalog), []string{lineSnap, recentSnap, live, newLive.URI}; !slices.Equal(got, want) {
		t.Errorf("snapshot records after Collect = %v, want %v", got, want)
	}
	if got := indexed(t, c, catalog+"/items"); !slices.Equal(got, []string{nestedDelta}) {
		t.Errorf("the index of the catalog below = %v", got)
	}
	if got := snapshots(t, c, catalog+"/items"); !slices.Equal(got, []string{nestedSnap}) {
		t.Errorf("the snapshot records of the catalog below = %v", got)
	}
	if got := read(); got != want {
		t.Fatalf("after: read = %s, want %s", got, want)
	}
	if res, err := c.Collect(ctx, catalog, keep); err != nil || res != (Collected{}) {
		t.Fatalf("second Collect = %+v, %v; want nothing left to do", res, err)
	}
}

// TestCollect_KeepsTheNewestSnapshotsWhateverTheirAge：一个月没人写入的
// catalog 早已远在窗口之外，但它最新的几个快照仍然留着，连同其中最旧那个
// 之后的每个 delta。那个快照就是切割线，被清掉的是它之前的东西。快照数
// 少于要保留数的 catalog 没有任何已失效的东西。
func TestCollect_KeepsTheNewestSnapshotsWhateverTheirAge(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	d1 := h.delta("users", "data", 45*day)
	d2 := h.delta("users", "data", 35*day)
	d3 := h.delta("users", "data", 30*day+12*time.Hour)
	s1 := h.snap("users", 40*day, 1, `{"k1":1}`, true)
	s2 := h.snap("users", 31*day, 2, `{"k1":1,"k2":2}`, true)
	s3 := h.snap("users", 30*day, 3, `{"k1":1,"k2":2,"k3":3}`, true)

	dead := func(keep Keep) (line TimeSeqID, deltas, snaps []string) {
		t.Helper()
		list, err := c.Collectable(ctx, "users", keep)
		if err != nil || list.Snap == nil || list.Snap.URI != s3 {
			t.Fatalf("Collectable(%+v) = %+v, %v", keep, list, err)
		}
		for _, d := range list.Deltas {
			deltas = append(deltas, d.URI)
		}
		for _, s := range list.Snaps {
			snaps = append(snaps, s.URI)
		}
		return list.Line, deltas, snaps
	}
	for _, tc := range []struct {
		keep   int
		line   TimeSeqID // 所保留的最旧快照的截止点
		deltas []string
		snaps  []string
	}{
		{1, h.at(30*day, 3), []string{d1, d2, d3}, []string{s1, s2}},
		{2, h.at(31*day, 2), []string{d1, d2}, []string{s1}},
		{3, h.at(40*day, 1), []string{d1}, nil},
	} {
		line, deltas, snaps := dead(Keep{Snaps: tc.keep, Window: 7 * day})
		if line != tc.line || !slices.Equal(deltas, tc.deltas) || !slices.Equal(snaps, tc.snaps) {
			t.Errorf("keeping %d: line %v, deltas %v, snaps %v;\nwant the line %v, deltas %v, snaps %v", tc.keep, line, deltas, snaps, tc.line, tc.deltas, tc.snaps)
		}
	}
	// 要保留的快照比现有的多：不管要求保留多少个，都没有任何已失效的东西。
	// “全部”也是一个数。
	for _, keep := range []int{4, 1 << 40, math.MaxInt} {
		if line, deltas, snaps := dead(Keep{Snaps: keep, Window: 7 * day}); line != (TimeSeqID{}) || len(deltas)+len(snaps) != 0 {
			t.Errorf("keeping %d of 3 snapshots: line %v, deltas %v, snaps %v; want nothing dead", keep, line, deltas, snaps)
		}
	}
	if res, err := c.Collect(ctx, "users", Keep{Snaps: math.MaxInt}); err != nil || res != (Collected{}) {
		t.Errorf("Collect keeping every snapshot = %+v, %v; want nothing collected", res, err)
	}

	// 默认保留两个。
	if res, err := c.Collect(ctx, "users", Keep{}); err != nil || res != (Collected{Deltas: 2, Snaps: 1}) {
		t.Fatalf("Collect = %+v, %v; want what lies before the second-newest snapshot", res, err)
	}
	if got := indexed(t, c, "users"); !slices.Equal(got, []string{d3}) {
		t.Errorf("index = %v, want the delta between the two kept snapshots", got)
	}
	if got := snapshots(t, c, "users"); !slices.Equal(got, []string{s2, s3}) {
		t.Errorf("snapshot records = %v, want the two newest", got)
	}
}

// TestCollect_ASnapshotSavedTwiceCountsOnce：两个快照目标不同的进程读到
// 同一状态，各自保存一个快照，于是这个 catalog 在同一个截止点上有两条
// 记录。它们是放在两处的同一个快照。保留两个快照指的是两个不同的截止点：
// 被保存了两次的那个和它之前的那个——共三条记录——绝不是把同一个快照算
// 两次、而把它之前的那个回收掉。保留一个时，它的两份副本都留下。
func TestCollect_ASnapshotSavedTwiceCountsOnce(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	d1 := h.delta("users", "data", 5*day)
	d2 := h.delta("users", "data", 3*day)
	h.delta("users", "data", 2*day)
	oldest := h.snap("users", 5*day, 1, `{"k1":1}`, true)
	older := h.snap("users", 3*day, 2, `{"k1":1,"k2":2}`, true)
	live := h.snap("users", 2*day, 3, `{"k1":1,"k2":2,"k3":3}`, true)
	// 与当前快照的截止点相同，由另一个进程保存到另一个 bucket。
	twinPath := objkey.SnapPath("users", h.at(2*day, 3).String())
	twin := objkey.BuildURI("mem", "snaps2", twinPath)
	if err := store.Bucket("snaps2").Put(ctx, twinPath, []byte(`{"k1":1,"k2":2,"k3":3}`)); err != nil {
		t.Fatal(err)
	}
	if err := redisOf(c).ZAdd(ctx, keyOf(c, ":s:users"), redis.Z{Score: h.at(2*day, 3).Score(), Member: twin}).Err(); err != nil {
		t.Fatal(err)
	}

	list, err := c.Collectable(ctx, "users", Keep{Snaps: 2, Window: day})
	if err != nil || list.Line != h.at(3*day, 2) || len(list.Snaps) != 1 || list.Snaps[0].URI != oldest || len(list.Deltas) != 1 || list.Deltas[0].URI != d1 {
		t.Fatalf("keeping two: %+v, %v; want the line at the stop before the one saved twice, and only what is before it dead", list, err)
	}
	if res, err := c.Collect(ctx, "users", Keep{Snaps: 2, Window: day}); err != nil || res != (Collected{Deltas: 1, Snaps: 1}) {
		t.Fatalf("Collect keeping two = %+v, %v", res, err)
	}
	if got, want := snapshots(t, c, "users"), []string{older, live, twin}; !slices.Equal(got, want) {
		t.Fatalf("snapshot records = %v, want %v: two stops, three records", got, want)
	}

	// 仅有的两条记录是同一个截止点的 catalog 只有一个快照：要保留两个时，
	// 没有任何已失效的东西。
	h2 := newHistory(t, c, store)
	h2.delta("solo", "data", 3*day)
	h2.snap("solo", 3*day, 1, `{"k1":1}`, true)
	if err := redisOf(c).ZAdd(ctx, keyOf(c, ":s:solo"), redis.Z{Score: h2.at(3*day, 1).Score(), Member: "mem://snaps2/solo/x.snap"}).Err(); err != nil {
		t.Fatal(err)
	}
	if list, err := c.Collectable(ctx, "solo", Keep{Snaps: 2, Window: day}); err != nil || list.Line != (TimeSeqID{}) {
		t.Fatalf("one stop recorded twice, keeping two: %+v, %v; want no line", list, err)
	}

	// 保留一个：切割线是被保存了两次的那个截止点，两份副本都留下。
	if res, err := c.Collect(ctx, "users", Keep{Snaps: 1, Window: day}); err != nil || res != (Collected{Deltas: 1, Snaps: 1}) {
		t.Fatalf("Collect keeping one = %+v, %v; want the older snapshot and the delta before the line", res, err)
	}
	if got, want := snapshots(t, c, "users"), []string{live, twin}; !slices.Equal(got, want) {
		t.Fatalf("snapshot records = %v, want both copies of the live one", got)
	}
	if exists(store, d2) || !exists(store, live) || !exists(store, twin) {
		t.Fatal("the delta before the line must be gone, and both copies of the live snapshot still there")
	}
	if doc, err := ReadString(ctx, c.List(ctx, "users")); err != nil || doc != `{"k1":1,"k2":2,"k3":3}` {
		t.Fatalf("read = %q, %v", doc, err)
	}
}

// TestCollect_TheLineIsATsSeq：切割线是某个快照的截止点，已失效的是按
// tsSeq 排在它之前的东西——不是按秒。
//
// 切割线由快照个数决定时，与该快照同一秒但 seq 更小的条目是已失效的，
// 截止点上的条目和它之后的那个则保留。切割线由窗口决定时，它是窗口之前
// 最新的快照：截止点刚好落在窗口之内的快照不是切割线，切割线与窗口之间
// 的 delta 也留下。没有窗口之前的快照，就没有任何已失效的东西。零值 Keep
// 是两个快照和七天。
func TestCollect_TheLineIsATsSeq(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)

	// 由个数决定：第二新的快照截止于十天前，在它那一秒的 seq 5 上。
	h.n = 999998
	before := h.delta("bycount", "data", 10*day+time.Second) // 前一秒，seq 999999
	h.n = 3
	below := h.delta("bycount", "data", 10*day)  // 快照自己的那一秒，seq 4
	atStop := h.delta("bycount", "data", 10*day) // seq 5：快照截止于的那次写入
	above := h.delta("bycount", "data", 10*day)  // seq 6
	h.snap("bycount", 10*day, 5, `{}`, true)
	h.snap("bycount", 9*day, 5, `{}`, true)

	// 由窗口决定：一个快照刚好在这七天之前，一个刚好在这七天之内，一个是
	// 现在的。
	h.n = 10
	old := h.delta("bywindow", "data", 7*day+20*time.Second)
	between := h.delta("bywindow", "data", 7*day+5*time.Second) // 在窗口之前，在切割线之后
	h.snap("bywindow", 7*day+10*time.Second, 5, `{}`, true)
	h.snap("bywindow", 7*day-10*time.Second, 5, `{}`, true)
	h.snap("bywindow", 0, 5, `{}`, true)

	uris := func(list *Collectable) (out []string) {
		for _, d := range list.Deltas {
			out = append(out, d.URI)
		}
		return out
	}
	for _, keep := range []Keep{{}, {Snaps: 2, Window: 7 * day}, {Snaps: -3, Window: -time.Hour}} {
		list, err := c.Collectable(ctx, "bycount", keep)
		if err != nil || list.Line != h.at(10*day, 5) || !slices.Equal(uris(list), []string{before, below}) || len(list.Snaps) != 0 {
			t.Fatalf("bycount, %+v: %+v, %v; want the line at the second-newest snapshot and dead what is before it: %s, %s", keep, list, err, before, below)
		}
		list, err = c.Collectable(ctx, "bywindow", keep)
		if err != nil || list.Line != h.at(7*day+10*time.Second, 5) || !slices.Equal(uris(list), []string{old}) || len(list.Snaps) != 0 {
			t.Fatalf("bywindow, %+v: %+v, %v; want the line at the snapshot from before the window and only %s dead", keep, list, err, old)
		}
	}
	if list, err := c.Collectable(ctx, "bywindow", Keep{Window: 8 * day}); err != nil || list.Line != (TimeSeqID{}) || len(list.Deltas) != 0 {
		t.Fatalf("bywindow, with eight days kept: %+v, %v; want no line and nothing dead", list, err)
	}
	if res, err := c.Collect(ctx, "bycount", Keep{}); err != nil || res != (Collected{Deltas: 2}) {
		t.Fatalf("Collect = %+v, %v; want the two deltas before the line", res, err)
	}
	if got := indexed(t, c, "bycount"); !slices.Equal(got, []string{atStop, above}) {
		t.Fatalf("index = %v; want the write at the stop and the one after it", got)
	}
	_ = between

	// 窗口可以是一秒及以上的任意长度。低于一秒就取默认值：零值、负值，以及
	// Go 会读作纳秒的裸数字。
	for keep, want := range map[Keep]Keep{
		{}:                                  {DefaultKeepSnaps, DefaultKeepWindow},
		{Snaps: 0, Window: -5 * day}:        {DefaultKeepSnaps, DefaultKeepWindow},
		{Snaps: 1, Window: 60}:              {1, DefaultKeepWindow},
		{Snaps: 1, Window: time.Second - 1}: {1, DefaultKeepWindow},
		{Snaps: 1, Window: time.Second}:     {1, time.Second},
		{Snaps: 1, Window: time.Minute}:     {1, time.Minute},
		{Snaps: 3, Window: time.Hour}:       {3, time.Hour},
		{Snaps: 5, Window: 365 * day}:       {5, 365 * day},
	} {
		if snaps, window := keep.rule(); snaps != want.Snaps || window != want.Window {
			t.Errorf("%+v.rule() = %d snapshots, %v; want %d and %v", keep, snaps, window, want.Snaps, want.Window)
		}
	}
}

// TestCollect_MaximumWindow：最大的时长保留这里的全部历史；把它取整到秒
// 时，不能让它变成一个负的保留窗口。
func TestCollect_MaximumWindow(t *testing.T) {
	c, store, ctx := newMemClient(t)
	h := newHistory(t, c, store)
	delta := h.delta("users", "data", 3*day)
	older := h.snap("users", 2*day, 2, `{"k1":1}`, true)
	newest := h.snap("users", day, 3, `{"k1":1}`, true)
	keep := Keep{Snaps: 1, Window: time.Duration(math.MaxInt64)}

	list, err := c.Collectable(ctx, "users", keep)
	if err != nil {
		t.Fatal(err)
	}
	if list.Line != (TimeSeqID{}) || len(list.Deltas)+len(list.Snaps) != 0 {
		t.Errorf("maximum window marked history dead: %+v", list)
	}
	if res, err := c.Collect(ctx, "users", keep); err != nil || res != (Collected{}) {
		t.Errorf("Collect with maximum window = %+v, %v; want nothing collected", res, err)
	}
	for _, uri := range []string{delta, older, newest} {
		if !exists(store, uri) {
			t.Errorf("maximum window deleted %s", uri)
		}
	}
}

// TestCollect_AWindowOfAMinute：窗口指的是从现在往回多远之内什么都不
// 回收，以 Redis 的时钟为准，它可以很短。切割线是截止点距今超过一分钟的
// 最新快照；它之前的东西被清掉，它自己和它之后的一切都留下。
func TestCollect_AWindowOfAMinute(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	old := h.delta("users", "data", 10*time.Minute)
	mid := h.delta("users", "data", 3*time.Minute)
	recent := h.delta("users", "data", 30*time.Second)
	oldSnap := h.snap("users", 10*time.Minute, 1, `{"k1":1}`, true)
	midSnap := h.snap("users", 3*time.Minute, 2, `{"k1":1,"k2":2}`, true)
	live := h.snap("users", 30*time.Second, 3, `{"k1":1,"k2":2,"k3":3}`, true)

	// 保留一小时的话，没有哪个快照在窗口之前。
	if res, err := c.Collect(ctx, "users", Keep{Snaps: 1, Window: time.Hour}); err != nil || res != (Collected{}) {
		t.Fatalf("Collect with an hour kept = %+v, %v; want nothing collected", res, err)
	}

	list, err := c.Collectable(ctx, "users", Keep{Snaps: 1, Window: time.Minute})
	if err != nil || list.Line != h.at(3*time.Minute, 2) {
		t.Fatalf("Collectable = %+v, %v; want the line at the snapshot of three minutes back", list, err)
	}
	if res, err := c.Collect(ctx, "users", Keep{Snaps: 1, Window: time.Minute}); err != nil || res != (Collected{Deltas: 1, Snaps: 1}) {
		t.Fatalf("Collect with a minute kept = %+v, %v; want the delta and the snapshot from ten minutes back", res, err)
	}
	if exists(store, old) || exists(store, oldSnap) || !exists(store, mid) || !exists(store, midSnap) || !exists(store, recent) || !exists(store, live) {
		t.Fatal("the objects from before the line must be gone, and those from the line on still there")
	}
	if got := indexed(t, c, "users"); !slices.Equal(got, []string{mid, recent}) {
		t.Fatalf("delta entries = %v, want %v", got, []string{mid, recent})
	}
	if got := snapshots(t, c, "users"); !slices.Equal(got, []string{midSnap, live}) {
		t.Fatalf("snapshot records = %v, want %v", got, []string{midSnap, live})
	}
	if doc, err := ReadString(ctx, c.List(ctx, "users")); err != nil || doc != `{"k1":1,"k2":2,"k3":3}` {
		t.Fatalf("read after the Collect = %q, %v", doc, err)
	}

	// 保留两个快照：窗口再短，两个都留下，连同较旧那个之后的 delta。
	h2 := newHistory(t, c, store)
	h2.delta("orders", "data", 10*time.Minute)
	h2.snap("orders", 10*time.Minute, 1, `{"k1":1}`, true)
	h2.delta("orders", "data", 5*time.Minute)
	h2.snap("orders", 5*time.Minute, 2, `{"k1":1,"k2":2}`, true)
	if res, err := c.Collect(ctx, "orders", Keep{Snaps: 2, Window: time.Second}); err != nil || res != (Collected{}) {
		t.Fatalf("Collect with two snapshots and a second kept = %+v, %v; want nothing collected", res, err)
	}
}

// TestCollect_AReadInFlight：一个 catalog 被写入了好几天，却从未被读取。
// 随后两次读取重叠；先完成的那次发布了这个 catalog 的第一个快照，而另
// 一次在此之前就已列出，这时还没有获取。
//
// 保留两个快照时——这是默认值——此刻的一次 Collect 什么都不删：只有一个
// 快照，所以它之前的一切仍属于被保留的部分，在途的读取是完整的。
//
// 保留一个快照时，同样的一次 Collect 会删掉那个快照已包含的东西，这次
// 读取就丢失了它列出过的对象。它会失败；它不会返回缺了那些写入的
// catalog，而下一次读取是完整的。
func TestCollect_AReadInFlight(t *testing.T) {
	const doc = `{"k1":1,"k2":2,"k3":3}`
	setup := func(t *testing.T) (*Client, context.Context, *ListResult, string) {
		c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
		h := newHistory(t, c, store)
		h.delta("users", "data", 5*day)
		h.delta("users", "data", 4*day)
		h.delta("users", "data", 3*day)
		early := c.List(ctx, "users") // 列出时还没有快照：三个 delta 全在，一个都没获取
		if early.Err != nil || early.LatestSnap != nil || len(early.Entries) != 3 {
			t.Fatalf("the early list = %+v", early)
		}
		// 另一次读取先完成；它的快照截止于第三个 delta。
		return c, ctx, early, h.snap("users", 3*day, 3, doc, true)
	}

	t.Run("two snapshots kept", func(t *testing.T) {
		c, ctx, early, _ := setup(t)
		if res, err := c.Collect(ctx, "users", Keep{Snaps: 2, Window: day}); err != nil || res != (Collected{}) {
			t.Fatalf("Collect = %+v, %v; want nothing deleted", res, err)
		}
		if got, err := ReadString(ctx, early); err != nil || got != doc {
			t.Fatalf("the early read = %s, %v; want it whole", got, err)
		}
	})
	t.Run("one snapshot kept", func(t *testing.T) {
		c, ctx, early, live := setup(t)
		if res, err := c.Collect(ctx, "users", Keep{Snaps: 1, Window: day}); err != nil || res != (Collected{Deltas: 2}) {
			t.Fatalf("Collect = %+v, %v; want the two deltas before the snapshot", res, err)
		}
		got, err := ReadString(ctx, early)
		if err == nil || !strings.Contains(err.Error(), "load deltas") {
			t.Fatalf("the early read = %q, %v; want it to fail on the collected deltas", got, err)
		}
		if snap, _ := liveSnap(ctx, c, "users"); snap == nil || snap.URI != live {
			t.Fatalf("the failed read changed the live snapshot: %+v", snap)
		}
		if got, err := ReadString(ctx, c.List(ctx, "users")); err != nil || got != doc {
			t.Fatalf("the next read = %s, %v", got, err)
		}
	})
}

// TestCollect_NothingWithoutASnapshot：从未做过快照的 catalog 没有任何
// 已失效的东西——它的 delta 就是全部——未知的 catalog 也一样。两者都不是
// 错误，也都用不到存储。
func TestCollect_NothingWithoutASnapshot(t *testing.T) {
	c, store, ctx := newMemClient(t)
	h := newHistory(t, c, store)
	uri := h.delta("users", "data", 100*day)
	for _, catalog := range []string{"users", "nobody"} {
		list, err := c.Collectable(ctx, catalog, Keep{Snaps: 1, Window: day})
		if err != nil || list.Snap != nil || len(list.Deltas)+len(list.Snaps) != 0 {
			t.Fatalf("Collectable(%s) = %+v, %v", catalog, list, err)
		}
		if res, err := c.Collect(ctx, catalog, Keep{Snaps: 1, Window: day}); err != nil || res != (Collected{}) {
			t.Fatalf("Collect(%s) = %+v, %v", catalog, res, err)
		}
	}
	if !exists(store, uri) || len(indexed(t, c, "users")) != 1 {
		t.Fatal("a catalog without a snapshot lost a delta")
	}
	for _, call := range []func() error{
		func() error { _, err := c.Collectable(ctx, "bad|name", Keep{}); return err },
		func() error { _, err := c.Collect(ctx, "bad|name", Keep{}); return err },
	} {
		if err := call(); err == nil || !strings.Contains(err.Error(), "invalid catalog") {
			t.Fatalf("err = %v, want invalid catalog", err)
		}
	}
}

// guarded 包装一个 bucket，让测试可以决定一次删除做什么。
type guarded struct {
	*mem.Bucket
	deleteErr func(path string) error // 结果为 nil：真的删除
}

func (g guarded) Delete(ctx context.Context, path string) error {
	if err := g.deleteErr(path); err != nil {
		return err
	}
	return g.Bucket.Delete(ctx, path)
}

// 针对删除本身的那些测试保留一个快照和一天，它们的当前快照截止于两天前：
// 它就是切割线，它之前的一切都是已失效的。
var keepLeast = Keep{Snaps: 1, Window: day}

// TestCollect_AnIndexEntryGoesOnlyAfterItsObject：先删对象，后删索引
// 条目，而且只在删除成功时才删条目。
//
//   - 一次失败的删除（没有权限）会保留条目和对象，被计数，并且就是返回的
//     那个错误——在其余部分回收完之后返回。
//   - 对象已经不在了算成功：它的条目被移除。
//   - 一旦删除能成功了，下一次 Collect 就把活干完。
func TestCollect_AnIndexEntryGoesOnlyAfterItsObject(t *testing.T) {
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store, ctx := mem.New(), context.Background()
	var (
		mu     sync.Mutex
		denied = map[string]bool{}
	)
	c := testClient(prefix, rdb, func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
		return guarded{Bucket: store.Bucket(bucket), deleteErr: func(path string) error {
			mu.Lock()
			defer mu.Unlock()
			if denied[path] {
				return errors.New("AccessDenied")
			}
			return nil
		}}, nil
	}, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)

	blocked := h.delta("users", "data", 5*day)
	missing := h.delta("users", "data", 4*day)
	plain := h.delta("users", "data", 3*day)
	blockedSnap := h.snap("users", 5*day, 1, `{"k1":1}`, true)
	h.snap("users", 2*day, 9, `{"k1":1,"k2":2,"k3":3}`, true)

	for _, uri := range []string{blocked, blockedSnap} {
		_, _, path, _ := objkey.ParseURI(uri)
		denied[path] = true
	}
	_, bucket, path, _ := objkey.ParseURI(missing)
	_ = store.Bucket(bucket).Delete(ctx, path) // 在 Collect 处理到它之前就已经不在了

	res, err := c.Collect(ctx, "users", keepLeast)
	if err == nil || !strings.Contains(err.Error(), "AccessDenied") || !strings.Contains(err.Error(), "2 objects") {
		t.Fatalf("err = %v, want the two refused deletes reported", err)
	}
	if res != (Collected{Deltas: 2, Snaps: 0, Failed: 2}) {
		t.Fatalf("Collect = %+v, want 2 deltas removed and 2 failures", res)
	}
	if got := indexed(t, c, "users"); !slices.Equal(got, []string{blocked}) {
		t.Fatalf("index = %v, want only the entry whose object could not be deleted", got)
	}
	if got := snapshots(t, c, "users"); len(got) != 2 || got[0] != blockedSnap {
		t.Fatalf("snapshot records = %v, want the one whose object could not be deleted and the live one", got)
	}
	if !exists(store, blocked) || !exists(store, blockedSnap) || exists(store, plain) {
		t.Fatal("storage does not match: the refused objects must remain, the plain one must be gone")
	}
	if got, err := ReadString(ctx, c.List(ctx, "users")); err != nil || got != `{"k1":1,"k2":2,"k3":3}` {
		t.Fatalf("read after a partial Collect = %s, %v", got, err)
	}

	mu.Lock()
	clear(denied)
	mu.Unlock()
	if res, err := c.Collect(ctx, "users", keepLeast); err != nil || res != (Collected{Deltas: 1, Snaps: 1}) {
		t.Fatalf("Collect once deletes work = %+v, %v; want the two leftovers", res, err)
	}
	if len(indexed(t, c, "users")) != 0 || len(snapshots(t, c, "users")) != 1 || exists(store, blocked) || exists(store, blockedSnap) {
		t.Fatal("leftovers remain after the second Collect")
	}
}

// TestCollect_ABackendThatCannotDelete：后端不是 storage.Deleter 时，
// 存储里和索引里都什么也不删，并且 Collect 会说明原因。
func TestCollect_ABackendThatCannotDelete(t *testing.T) {
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store, ctx := mem.New(), context.Background()
	type plain struct{ storage.Storage } // 只有 Get 和 Put
	c := testClient(prefix, rdb, func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
		return plain{store.Bucket(bucket)}, nil
	}, WithSnapTarget("mem", "snaps"))
	h := newHistory(t, c, store)
	dead := h.delta("users", "data", 5*day)
	deadSnap := h.snap("users", 5*day, 1, `{"k1":1}`, true)
	h.snap("users", 2*day, 9, `{"k1":1}`, true)

	res, err := c.Collect(ctx, "users", keepLeast)
	if !errors.Is(err, storage.ErrDeleteNotSupported) || res != (Collected{Failed: 2}) {
		t.Fatalf("Collect = %+v, %v; want ErrDeleteNotSupported and two failures", res, err)
	}
	if !exists(store, dead) || !exists(store, deadSnap) || len(indexed(t, c, "users")) != 1 || len(snapshots(t, c, "users")) != 2 {
		t.Fatal("something was deleted")
	}
}

// TestCollect_ManyEntriesAndFailuresInBetween：一段比一轮更长的历史——
// delta 的和快照的都是——会被回收到底；前面某一轮里删不掉的条目，既不会
// 挡住后面的轮次，也不会被无休止地重试。
func TestCollect_ManyEntriesAndFailuresInBetween(t *testing.T) {
	rdb := redisTestDB(t, 13)
	prefix := testPrefix(t)
	cleanupKeys(t, rdb, prefix+":*")
	store, ctx := mem.New(), context.Background()
	denied := map[string]bool{}
	attempts := 0
	c := testClient(prefix, rdb, func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
		return guarded{Bucket: store.Bucket(bucket), deleteErr: func(path string) error {
			attempts++
			if denied[path] {
				return errors.New("AccessDenied")
			}
			return nil
		}}, nil
	}, WithSnapTarget("mem", "snaps"))

	const total = 2*collectPage + 300
	start := time.Now().Unix() - 3*86400 // 一切都从三天前开始
	pipe := rdb.Pipeline()
	for i := 1; i <= total; i++ {
		id := TimeSeqID{Timestamp: start + int64(i/10), SeqID: int64(i%10 + 1)}
		path := objkey.DeltaPath("users", fmt.Sprintf("%032x", i))
		_ = putDelta(store, "data", path, "/a", MergeTypeReplace, `1`)
		pipe.ZAdd(ctx, prefix+":d:users", redis.Z{Score: id.Score(), Member: objkey.BuildURI("mem", "data", path)})
		if i == 3 || i == 4 || i == collectPage+7 {
			denied[path] = true
		}
	}
	const totalSnaps = collectPage + 200
	for i := 1; i <= totalSnaps; i++ {
		stop := TimeSeqID{Timestamp: start + int64(i), SeqID: 1}
		path := objkey.SnapPath("users", stop.String())
		_ = store.Bucket("snaps").Put(ctx, path, []byte(`{"a":1}`))
		pipe.ZAdd(ctx, prefix+":s:users", redis.Z{Score: stop.Score(), Member: objkey.BuildURI("mem", "snaps", path)})
		if i == 5 {
			denied[path] = true
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	newHistory(t, c, store).snap("users", 2*day, 9, `{"a":1}`, true)

	list, err := c.Collectable(ctx, "users", keepLeast)
	if err != nil || len(list.Deltas) != total || len(list.Snaps) != totalSnaps {
		t.Fatalf("Collectable listed %d deltas and %d snapshots, %v; want %d and %d", len(list.Deltas), len(list.Snaps), err, total, totalSnaps)
	}
	res, err := c.Collect(ctx, "users", keepLeast)
	if err == nil || res != (Collected{Deltas: total - 3, Snaps: totalSnaps - 1, Failed: 4}) {
		t.Fatalf("Collect = %+v, %v; want %d deltas and %d snapshots removed and 4 failures", res, err, total-3, totalSnaps-1)
	}
	if attempts != total+totalSnaps {
		t.Errorf("%d delete attempts for %d entries: each is tried once per Collect", attempts, total+totalSnaps)
	}
	if left := indexed(t, c, "users"); len(left) != 3 {
		t.Fatalf("%d entries left in the index, want the 3 whose objects remain", len(left))
	}
	if left := snapshots(t, c, "users"); len(left) != 2 {
		t.Fatalf("%d snapshot records left, want the one whose object remains and the live one", len(left))
	}
}

// TestCollect_RealWritesStayReadable 走完一个 catalog 的整个生命周期，
// 不预置任何东西：经由 WriteNotify 的写入、由读取保存的快照、一次
// Collect、更多写入、又一次 Collect。每一步之后，读取这个 catalog 得到的
// 都是它全部写入的总和；每次 Collect 移除的恰好是当前快照之前的东西——
// 第二次还包括第一轮的快照。
//
// 保留一个快照和一秒。紧跟在读取之后的一次 Collect 什么也找不到：快照的
// 截止点在窗口之内。等它老到超过这一秒，它就是切割线，它之前的写入被
// 清掉，精确到 tsSeq：这些写入和它截止于的那次写入都是在同一瞬间做出的。
func TestCollect_RealWritesStayReadable(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	const catalog = "acme/c42/orders"
	want := map[string]any{}
	var bodies []string
	n := 0
	write := func() {
		n++
		bodies = append(bodies, writeDelta(t, c, store, catalog, "/", MergeTypeRFC7396, fmt.Sprintf(`{"k%d":%d}`, n, n)).URI)
		want[fmt.Sprintf("k%d", n)] = float64(n)
	}
	readAndSnapshot := func() *SnapInfo {
		t.Helper()
		list := c.List(ctx, catalog)
		got, err := ReadMap(ctx, list)
		if err != nil || fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("read = %v, %v; want %v", got, err, want)
		}
		if len(list.Entries) == 0 {
			return list.LatestSnap
		}
		stop := list.Entries[len(list.Entries)-1].TsSeq
		var snap *SnapInfo
		if !waitFor(func() bool { snap, _ = liveSnap(ctx, c, catalog); return snap != nil && snap.StopTsSeq == stop }) {
			t.Fatal("the read's snapshot was not published")
		}
		return snap
	}

	var firstSnap *SnapInfo
	for round, wantRes := range []Collected{{Deltas: 3}, {Deltas: 4, Snaps: 1}} {
		write()
		write()
		write()
		write()
		snap := readAndSnapshot()
		if round == 0 {
			firstSnap = snap
			if res, err := c.Collect(ctx, catalog, Keep{Snaps: 1, Window: time.Second}); err != nil || res != (Collected{}) {
				t.Fatalf("Collect while the snapshot is inside the window = %+v, %v; want nothing collected", res, err)
			}
		}
		time.Sleep(2100 * time.Millisecond) // 快照老到超出窗口

		res, err := c.Collect(ctx, catalog, Keep{Snaps: 1, Window: time.Second})
		if err != nil || res != wantRes {
			t.Fatalf("round %d: Collect = %+v, %v; want %+v", round, res, err, wantRes)
		}
		if left := indexed(t, c, catalog); len(left) != 1 {
			t.Fatalf("round %d: %d entries left in the index, want the newest write only", round, len(left))
		}
		if !exists(store, snap.URI) {
			t.Fatalf("round %d: the live snapshot was deleted", round)
		}
		readAndSnapshot()
	}
	if exists(store, firstSnap.URI) {
		t.Error("the first round's snapshot is still in storage after the second Collect")
	}
	for i, uri := range bodies {
		if newest := i == len(bodies)-1; exists(store, uri) != newest {
			t.Errorf("body %d of %d: in storage = %v; only the newest write's body should be left", i+1, len(bodies), !newest)
		}
	}
	if got := snapshots(t, c, catalog); len(got) != 1 {
		t.Errorf("snapshot records = %v, want the live one only", got)
	}
}

// TestCollect_StopsDeletingWhenItsContextIsDone：被要求停止的 Collect
// 不再删除任何东西。它还没处理到的对象不会去尝试，被叫停打断的那一次删除
// 也不是“没删成”，所以都不计为失败；这次运行以 context 的错误结束，下一次
// 运行从这次停下的地方接着做。
func TestCollect_StopsDeletingWhenItsContextIsDone(t *testing.T) {
	for name, interrupted := range map[string]bool{
		"the stop comes after a delete": false, // 第三次删除照常完成，随后被要求停止
		"the stop cuts a delete short":  true,  // 第三次删除进行到一半被打断，像网络请求那样返回 context 的错误
	} {
		t.Run(name, func(t *testing.T) {
			rdb := redisTestDB(t, 13)
			prefix := testPrefix(t)
			cleanupKeys(t, rdb, prefix+":*")
			store := mem.New()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			deletes := 0
			c := testClient(prefix, rdb, func(_ storage.Kind, _, bucket string) (storage.Storage, error) {
				return guarded{Bucket: store.Bucket(bucket), deleteErr: func(string) error {
					if deletes++; deletes == 3 {
						cancel()
						if interrupted {
							return ctx.Err()
						}
					}
					return nil
				}}, nil
			}, WithSnapTarget("mem", "snaps"))
			h := newHistory(t, c, store)
			for i := 0; i < 10; i++ {
				h.delta("users", "data", 5*day)
			}
			h.snap("users", 2*day, 99, `{"k1":1}`, true)

			res, err := c.Collect(ctx, "users", keepLeast)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v, want the context's error", err)
			}
			if deletes != 3 || res.Failed != 0 {
				t.Fatalf("%d deletes were tried and %d counted as failed; want 3 and 0 (result %+v)", deletes, res.Failed, res)
			}

			// 下一次运行把活干完：已经不在的对象计为已删除，剩下的现在删除。
			res, err = c.Collect(context.Background(), "users", keepLeast)
			if err != nil || res != (Collected{Deltas: 10}) {
				t.Fatalf("the next run = %+v, %v; want all ten entries collected", res, err)
			}
		})
	}
}
