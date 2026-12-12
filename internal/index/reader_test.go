package index

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestARecordThatIsNotAURIFailsTheRead：快照记录是一个 URI。不是 URI 的
// 记录——比如早期版本存的 [tsSeq, uri] 数组——会让它所在 catalog 的读取
// 失败，错误里会指明这条记录。它不会被当作“没有快照”，那样会重放一份可能
// 已被修剪的日志；也没有东西会替换它：快照只在一次读取成功之后才保存。
// 修复办法就是移除这条记录。
func TestARecordThatIsNotAURIFailsTheRead(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	ctx := context.Background()

	stop := write(t, x, "users", 1)
	old := `["` + stop.String() + `","` + snapURI("users", stop) + `"]`
	if err := rdb.ZAdd(ctx, x.snapKey("users"), redis.Z{Score: stop.Score(), Member: old}).Err(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if l := x.List(ctx, "users"); l.Err == nil || !strings.Contains(l.Err.Error(), "invalid index entry") {
			t.Fatalf("List = %+v; want the record reported as invalid", l)
		}
	}
	if _, err := x.DeadSnaps(ctx, "users", 1, 24*time.Hour, 0, 10); err == nil {
		t.Fatal("a Collect over the invalid record reported no error")
	}
	if members := rdb.ZRange(ctx, x.snapKey("users"), 0, -1).Val(); len(members) != 1 || members[0] != old {
		t.Fatalf("records = %v; the invalid one must be left as it is", members)
	}

	rdb.ZRem(ctx, x.snapKey("users"), old)
	if l := x.List(ctx, "users"); l.Err != nil || l.Snap != nil || len(l.Deltas) != 1 {
		t.Fatalf("List after removing the record = %+v; want the log from its start", l)
	}
}

// TestIterateSnapsBatchBackup 是对最主要用例的测试：IterateSnaps 交出每个
// catalog 的当前快照——有多个快照的 catalog 只交出当前的那个——这样备份
// 工具不必列出 bucket 就能枚举全部当前快照对象。带 "/" 的 catalog 名会
// 完整地返回。
func TestIterateSnapsBatchBackup(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)

	ctx := context.Background()
	stops := map[string]TimeSeqID{
		"users":           {1700000100, 500},
		"acme/c42/orders": {1700000110, 999},
		"acme/.common":    {1700000050, 7},
	}

	for catalog, stop := range stops {
		older := TimeSeqID{Timestamp: stop.Timestamp - 60, SeqID: 1}
		for _, s := range []TimeSeqID{stop, older} {
			record(t, x, catalog, s, snapURI(catalog, s))
		}
	}
	// 同一批 catalog 的其他键不是快照。
	write(t, x, "users", 1)

	all := make(map[string]SnapInfo)
	if err := x.IterateSnaps(ctx, func(catalog string, snap SnapInfo) bool {
		all[catalog] = snap
		return true
	}); err != nil {
		t.Fatalf("IterateSnaps: %v", err)
	}
	if got := len(all); got != len(stops) {
		t.Fatalf("IterateSnaps yielded %v, want the %d catalogs", all, len(stops))
	}
	for catalog, want := range stops {
		got, ok := all[catalog]
		if !ok {
			t.Errorf("missing catalog %q from IterateSnaps", catalog)
			continue
		}
		if got.StopTsSeq != want || got.URI != snapURI(catalog, want) {
			t.Errorf("catalog %q: got %+v, want the live snapshot at %v", catalog, got, want)
		}
	}
}

// TestListOfACatalogThatHasNothing 覆盖“没有快照、没有写入”的路径。
func TestListOfACatalogThatHasNothing(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)

	if l := x.List(context.Background(), "never-written"); l.Err != nil || l.Snap != nil || len(l.Deltas) != 0 {
		t.Fatalf("List = %+v; want nothing and no error", l)
	}
}

// TestIterateSnapsEarlyStop 确认 IterateSnaps 遵从 fn 返回的 false（调用方
// 中途停止迭代），不会走完每个 catalog——备份工具做有预算的扫描时依赖的
// 正是这一性质。
func TestIterateSnapsEarlyStop(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)

	ctx := context.Background()
	for i := 0; i < 50; i++ {
		cat := fmt.Sprintf("c%02d", i)
		ts := TimeSeqID{Timestamp: 1700000000 + int64(i), SeqID: 1}
		record(t, x, cat, ts, snapURI(cat, ts))
	}

	var seen int
	err := x.IterateSnaps(ctx, func(string, SnapInfo) bool {
		seen++
		return seen < 3 // 第 3 项之后要求停止
	})
	if err != nil {
		t.Fatalf("IterateSnaps: %v", err)
	}
	if seen != 3 {
		t.Fatalf("early-stop: callback ran %d times, want 3", seen)
	}
}

// TestWindowSeconds：窗口按整秒保留，并且绝不比所要求的短。
func TestWindowSeconds(t *testing.T) {
	for window, want := range map[time.Duration]int64{
		time.Second:                                1,
		time.Second + 1:                            2,
		1900 * time.Millisecond:                    2,
		2 * time.Second:                            2,
		time.Minute:                                60,
		7 * 24 * time.Hour:                         604800,
		7*24*time.Hour + time.Nanosecond:           604801,
		time.Duration(math.MaxInt64):               9223372037,
		time.Duration(math.MaxInt64) - time.Second: 9223372036,
		9223372036 * time.Second:                   9223372036,
	} {
		if got := windowSeconds(window); got != want {
			t.Errorf("windowSeconds(%v) = %d, want %d", window, got, want)
		}
	}
}

// TestIterateSnapsStopsWhenItsContextIsDone：context 一旦结束，遍历就以它的
// 错误结束，而且不会再为这一批里剩下的 catalog 调用 fn——那里的每次调用都
// 只会以同样的方式失败。
func TestIterateSnapsStopsWhenItsContextIsDone(t *testing.T) {
	rdb, prefix := indexTestRedis(t)
	x := New(rdb, prefix)
	for i := 0; i < 20; i++ {
		catalog := fmt.Sprintf("c%02d", i)
		stop := TimeSeqID{Timestamp: 1700000000, SeqID: int64(i + 1)}
		record(t, x, catalog, stop, snapURI(catalog, stop))
	}
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	err := x.IterateSnaps(ctx, func(string, SnapInfo) bool {
		if calls++; calls == 3 {
			cancel()
		}
		return true
	})
	if !errors.Is(err, context.Canceled) || calls != 3 {
		t.Fatalf("IterateSnaps = %v after %d calls; want context.Canceled after 3", err, calls)
	}
}
