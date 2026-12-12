package lake

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/storage/cached"
	"github.com/hkloudou/lake/v3/storage/mem"
)

// oneCatalog 是这样一个 Sampler 的 names 函数：它读取的就是它的 key 所
// 指名的那个 catalog——单文档的情形。
func oneCatalog(key string) []string { return []string{key} }

// TestNewSamplerValidates：indicator 原样嵌入 Redis 的派生值缓存键
// "lake3:m:<indicator>"，所以 NewSampler 对它强制使用 catalog 的字符集；
// names 函数或 loader 为 nil 同样是程序员的错误。
func TestNewSamplerValidates(t *testing.T) {
	loader := func(context.Context, string, []*ListResult) (int, error) { return 0, nil }

	for _, ok := range []string{"x", "user-stats", "a/b", "A-B_c", ".system/risk"} {
		NewSampler(ok, oneCatalog, loader) // 不能 panic
	}
	mustPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s: expected panic, got none", name)
			}
		}()
		fn()
	}
	for _, bad := range []string{"", "a:b", "a|b", "(paren", "has space", "a.b", "\u4e2d\u6587"} {
		mustPanic("indicator "+bad, func() { NewSampler(bad, oneCatalog, loader) })
	}
	mustPanic("nil names", func() { NewSampler[string, int]("x", nil, loader) })
	mustPanic("nil loader", func() { NewSampler[string, int]("x", oneCatalog, nil) })
}

// TestSampleField 固定一个 key 如何变成它在派生值缓存里的 hash 字段：
// 字符串的 JSON 或元组的 JSON，所以任何两个 key 都不可能共用一个字段。
func TestSampleField(t *testing.T) {
	if got, err := sampleField("c42"); err != nil || got != `"c42"` {
		t.Errorf(`string key: got %s, %v; want "c42"`, got, err)
	}
	if got, err := sampleField([2]string{"A", "c42"}); err != nil || got != `["A","c42"]` {
		t.Errorf(`pair key: got %s, %v; want ["A","c42"]`, got, err)
	}
	if got, err := sampleField([3]string{"A", "c42", "2026-11"}); err != nil || got != `["A","c42","2026-11"]` {
		t.Errorf("triple key: got %s, %v", got, err)
	}
	if got, err := sampleField([4]string{"a", "b", "c", "d"}); err != nil || got != `["a","b","c","d"]` {
		t.Errorf("quad key: got %s, %v", got, err)
	}

	// 普通的字符串 key 可以是一个完整的 catalog 名。
	if got, err := sampleField("acme/c42/orders"); err != nil || got != `"acme/c42/orders"` {
		t.Errorf("string key with slashes: got %s, %v", got, err)
	}
	// 字符串相同，元组长度不同：是不同的 key，对应不同的字段。
	pair, _ := sampleField([2]string{"a", "b"})
	single, _ := sampleField("a")
	if pair == single {
		t.Errorf("a string key and a tuple key share the field %s", pair)
	}

	// 少写一个元素的数组字面量能通过编译，缺的位置上是 ""；这必须是一个
	// 错误，而不是去读取别的某个 catalog。
	for name, bad := range map[string]func() (string, error){
		"empty string":       func() (string, error) { return sampleField("") },
		"short pair literal": func() (string, error) { return sampleField([2]string{"A"}) },
		"empty middle":       func() (string, error) { return sampleField([3]string{"A", "", "x"}) },
		"invalid utf-8":      func() (string, error) { return sampleField([2]string{"A", "\xff"}) },
		// 用 "/" 连接后，这两个 key 指名的就是 ["a","b","c"] 所指名的东西。
		"slash in first":  func() (string, error) { return sampleField([2]string{"a/b", "c"}) },
		"slash in second": func() (string, error) { return sampleField([2]string{"a", "b/c"}) },
	} {
		if got, err := bad(); err == nil {
			t.Errorf("%s: expected an error, got field %s", name, got)
		}
	}
}

// TestInputsVersion 固定有效性令牌：每个输入的名字和最新的 tsSeq。
// 快照吸收这些 delta 不能改变它；一次写入、移除最新的写入，或者换成另
// 一组名字，则必须改变它。
func TestInputsVersion(t *testing.T) {
	ts := index.TimeSeqID{Timestamp: 1700000000, SeqID: 5}
	own := func(l ListResult) *ListResult { l.catalog = "A/c42/orders"; return &l }
	withDeltas := own(ListResult{Entries: []index.DeltaInfo{{TsSeq: index.TimeSeqID{Timestamp: 1700000000, SeqID: 4}}, {TsSeq: ts}}})
	shared := &ListResult{catalog: "_common/c42/profile"}

	got := inputsVersion([]*ListResult{withDeltas, shared})
	if want := "A/c42/orders@1700000000_5,_common/c42/profile@0_0"; got != want {
		t.Fatalf("version = %q, want %q", got, want)
	}
	absorbed := own(ListResult{LatestSnap: &index.SnapInfo{StopTsSeq: ts}})
	if after := inputsVersion([]*ListResult{absorbed, shared}); after != got {
		t.Errorf("a snapshot absorbing the deltas changed the version: %q -> %q", got, after)
	}

	written := &ListResult{catalog: shared.catalog, Entries: []index.DeltaInfo{{TsSeq: index.TimeSeqID{Timestamp: 1700000001, SeqID: 1}}}}
	if inputsVersion([]*ListResult{withDeltas, written}) == got {
		t.Error("a write to the second input must change the version")
	}
	removed := own(ListResult{Entries: withDeltas.Entries[:1]})
	if inputsVersion([]*ListResult{removed, shared}) == got {
		t.Error("removing the newest write must change the version")
	}
	if inputsVersion([]*ListResult{withDeltas, {catalog: "_common/c42/billing"}}) == got {
		t.Error("reading a different catalog must change the version")
	}
}

// TestSampleRejectsBadKeyBeforeAnything：无效的 key 只针对这一个 key
// 报错，names 函数和 loader 都不会为它运行。
func TestSampleRejectsBadKeyBeforeAnything(t *testing.T) {
	c := newDeadClient(t)
	called := false
	s := NewSampler("risk",
		func(k [2]string) []string { called = true; return []string{k[0] + "/" + k[1]} },
		func(context.Context, [2]string, []*ListResult) (int, error) { called = true; return 0, nil })

	if _, err := s.Sample(context.Background(), c, [2]string{"A"}); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("short key: err = %v, want an empty-element error", err)
	}
	if called {
		t.Fatal("names/loader must not run for an invalid key")
	}
}

// TestSampleWithoutClientOrCatalogs：其余的误用情形都是按 key 报告的
// 错误，绝不会 panic。
func TestSampleWithoutClientOrCatalogs(t *testing.T) {
	loader := func(context.Context, string, []*ListResult) (int, error) { return 0, nil }

	if _, err := NewSampler("x", oneCatalog, loader).Sample(context.Background(), nil, "users"); err == nil {
		t.Error("nil Client: expected an error")
	}

	c := newDeadClient(t)
	none := NewSampler("x", func(string) []string { return nil }, loader)
	if _, err := none.Sample(context.Background(), c, "users"); err == nil || !strings.Contains(err.Error(), "reads no catalog") {
		t.Errorf("no catalogs: err = %v", err)
	}

	// names 函数产生了无效的 catalog 名：这次列出会报告它，loader 始终不会
	// 运行。
	ran := false
	bad := NewSampler("x", func(k string) []string { return []string{k + "//profile"} },
		func(context.Context, string, []*ListResult) (int, error) { ran = true; return 0, nil })
	if _, err := bad.Sample(context.Background(), c, "users"); err == nil || !strings.Contains(err.Error(), "invalid catalog") {
		t.Errorf("invalid catalog name: err = %v", err)
	}
	if ran {
		t.Error("loader must not run when an input failed to list")
	}
}

// TestBatchSample_EmptyAndDuplicateKeys：不传 key，得到空 map；同一个
// key 给了两次，只算一个条目。
func TestBatchSample_EmptyAndDuplicateKeys(t *testing.T) {
	c := newDeadClient(t)
	s := NewSampler("x", oneCatalog, func(context.Context, string, []*ListResult) (int, error) { return 0, nil })
	if out := s.Batch(context.Background(), c, nil); len(out) != 0 {
		t.Fatalf("expected empty result, got %v", out)
	}
	// 这里索引 Redis 连不上，所以每个 key 都报告列出时的错误——每个不同的
	// key 报告一次。
	out := s.Batch(context.Background(), c, []string{"a", "b", "a"})
	if len(out) != 2 || out["a"] == nil || out["a"].Err == nil || out["b"] == nil || out["b"].Err == nil {
		t.Fatalf("expected one error entry per distinct key, got %+v", out)
	}
}

// 这些测试对着 Redis 端到端地运行 Sampler。所用的命名方式正是 Sampler
// 为之设计的那一种——"<tenant>/<company>/<field>"，另有一个 "_common"
// 租户存放每个租户都要读取的数据——但 Lake 里没有任何东西知道这种布局：
// 它只存在于每个测试的 names 函数里。

type nDoc struct {
	N int `json:"n"`
}

// sumOfInputs 是一个 loader，把每个输入文档的 "n" 加起来。
func sumOfInputs(runs *atomic.Int64) func(context.Context, [2]string, []*ListResult) (int, error) {
	return func(ctx context.Context, _ [2]string, in []*ListResult) (int, error) {
		runs.Add(1)
		sum := 0
		for _, l := range in {
			doc, err := Read[nDoc](ctx, l)
			if err != nil {
				return 0, err
			}
			sum += doc.N
		}
		return sum, nil
	}
}

// ownAndCommon：租户自己的 orders 文档，加上共享的 profile 文档。
func ownAndCommon(k [2]string) []string {
	return []string{k[0] + "/" + k[1] + "/orders", "_common/" + k[1] + "/profile"}
}

// TestSampleRecomputesWhenAnyInputChanges 用一个测试说明 Sampler 的
// 契约：只要它读取的每个 catalog 都没变，值就一直被缓存；对其中任何一个
// 的写入——租户自己的也好，共享的也好——都会让它重新计算。
func TestSampleRecomputesWhenAnyInputChanges(t *testing.T) {
	c, store, ctx := newMemClient(t)
	const cc = "c42"
	writeDelta(t, c, store, "A/"+cc+"/orders", "/", MergeTypeReplace, `{"n":1}`)
	writeDelta(t, c, store, "_common/"+cc+"/profile", "/", MergeTypeReplace, `{"n":10}`)

	var runs atomic.Int64
	risk := NewSampler("risk", ownAndCommon, sumOfInputs(&runs))
	key := [2]string{"A", cc}
	expect := func(step string, want int, wantRuns int64) {
		t.Helper()
		v, err := risk.Sample(ctx, c, key)
		if err != nil || v != want || runs.Load() != wantRuns {
			t.Fatalf("%s: v=%d err=%v runs=%d, want v=%d runs=%d", step, v, err, runs.Load(), want, wantRuns)
		}
	}

	expect("first call computes", 11, 1)
	expect("unchanged inputs hit the cache", 11, 1)

	writeDelta(t, c, store, "_common/"+cc+"/profile", "/", MergeTypeReplace, `{"n":20}`)
	expect("a write to the shared input recomputes", 21, 2)

	writeDelta(t, c, store, "A/"+cc+"/orders", "/", MergeTypeReplace, `{"n":2}`)
	expect("a write to the own input recomputes", 22, 3)
	expect("and the new value is cached", 22, 3)

	// 派生值缓存里每个 key 一个字段，以 key 的 JSON 命名。
	if ok, err := c.sampleRdb.HExists(ctx, c.idx.SampleKey("risk"), `["A","c42"]`).Result(); err != nil || !ok {
		t.Fatalf(`memo field ["A","c42"] missing: ok=%v err=%v`, ok, err)
	}

	// 另一个租户，同一家公司：有它自己的字段，也有它自己的一次计算。
	writeDelta(t, c, store, "B/"+cc+"/orders", "/", MergeTypeReplace, `{"n":5}`)
	if v, err := risk.Sample(ctx, c, [2]string{"B", cc}); err != nil || v != 25 || runs.Load() != 4 {
		t.Fatalf("tenant B: v=%d err=%v runs=%d, want 25 with one more run", v, err, runs.Load())
	}
	expect("tenant A is untouched by tenant B's write", 22, 4)
}

// TestSampleSurvivesSnapshot：一次把 delta 变成快照的读取，改变的是
// 文档的存储方式，不是文档的内容——缓存的值仍然有效。
func TestSampleSurvivesSnapshot(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":7}`)

	var runs atomic.Int64
	s := NewSampler("n", oneCatalog, func(ctx context.Context, _ string, in []*ListResult) (int, error) {
		runs.Add(1)
		doc, err := Read[nDoc](ctx, in[0]) // 这次读取在后台保存一个快照
		if err != nil {
			return 0, err
		}
		return doc.N, nil
	})
	if v, err := s.Sample(ctx, c, "users"); err != nil || v != 7 {
		t.Fatalf("first Sample: v=%d err=%v", v, err)
	}
	if !waitFor(func() bool { snap, _ := liveSnap(ctx, c, "users"); return snap != nil }) {
		t.Fatal("snapshot not persisted")
	}
	if l := c.List(ctx, "users"); l.Err != nil || len(l.Entries) != 0 || l.LatestSnap == nil {
		t.Fatalf("test setup: the listing must now be snapshot-only, got %+v", l)
	}
	if v, err := s.Sample(ctx, c, "users"); err != nil || v != 7 || runs.Load() != 1 {
		t.Fatalf("Sample after snapshot: v=%d err=%v runs=%d, want the cached 7", v, err, runs.Load())
	}
}

// TestSampleNamesArePartOfTheVersion：两个 Sampler 的 indicator 和 key
// 相同，但读取不同的 catalog，它们绝不会返回对方的条目——names 函数被
// 修改并重新部署时，发生的也是同一件事。
func TestSampleNamesArePartOfTheVersion(t *testing.T) {
	c, _, ctx := newMemClient(t)
	loader := func(v int) func(context.Context, string, []*ListResult) (int, error) {
		return func(context.Context, string, []*ListResult) (int, error) { return v, nil }
	}
	before := NewSampler("ind", func(k string) []string { return []string{k + "/a"} }, loader(1))
	after := NewSampler("ind", func(k string) []string { return []string{k + "/a", k + "/b"} }, loader(2))

	if v, err := before.Sample(ctx, c, "x"); err != nil || v != 1 {
		t.Fatalf("before: v=%d err=%v", v, err)
	}
	if v, err := after.Sample(ctx, c, "x"); err != nil || v != 2 {
		t.Fatalf("after the names changed: v=%d err=%v, want a recomputed 2", v, err)
	}
}

// TestBatchSample_HitsMissesAndSharedInput：一次调用里有很多 key——
// 结果按 key 返回，已缓存的 key 不运行 loader，对几个 key 共用的 catalog
// 的一次写入恰好只让这几个 key 重新计算。
func TestBatchSample_HitsMissesAndSharedInput(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "A/c1/orders", "/", MergeTypeReplace, `{"n":1}`)
	writeDelta(t, c, store, "B/c1/orders", "/", MergeTypeReplace, `{"n":2}`)
	writeDelta(t, c, store, "A/c2/orders", "/", MergeTypeReplace, `{"n":3}`)
	writeDelta(t, c, store, "_common/c1/profile", "/", MergeTypeReplace, `{"n":10}`)
	writeDelta(t, c, store, "_common/c2/profile", "/", MergeTypeReplace, `{"n":20}`)

	var runs atomic.Int64
	risk := NewSampler("risk", ownAndCommon, sumOfInputs(&runs))
	a1, b1, a2 := [2]string{"A", "c1"}, [2]string{"B", "c1"}, [2]string{"A", "c2"}
	keys := [][2]string{a1, b1, a2, a1} // 重复的 key 只算一个条目

	check := func(step string, want map[[2]string]int, wantRuns int64) {
		t.Helper()
		out := risk.Batch(ctx, c, keys)
		if len(out) != len(want) {
			t.Fatalf("%s: %d results, want %d", step, len(out), len(want))
		}
		for k, w := range want {
			r := out[k]
			if r == nil || r.Err != nil || r.Value != w {
				t.Fatalf("%s: key %v = %+v, want %d", step, k, r, w)
			}
		}
		if got := runs.Load(); got != wantRuns {
			t.Fatalf("%s: loader ran %d times in total, want %d", step, got, wantRuns)
		}
	}

	check("first batch computes every key", map[[2]string]int{a1: 11, b1: 12, a2: 23}, 3)
	check("second batch is all hits", map[[2]string]int{a1: 11, b1: 12, a2: 23}, 3)

	writeDelta(t, c, store, "_common/c1/profile", "/", MergeTypeReplace, `{"n":100}`)
	check("a write to c1's shared document recomputes A/c1 and B/c1 only", map[[2]string]int{a1: 101, b1: 102, a2: 23}, 5)

	writeDelta(t, c, store, "B/c1/orders", "/", MergeTypeReplace, `{"n":7}`)
	check("a write to one tenant's document recomputes that key only", map[[2]string]int{a1: 101, b1: 107, a2: 23}, 6)

	if n, err := c.sampleRdb.HLen(ctx, c.idx.SampleKey("risk")).Result(); err != nil || n != 3 {
		t.Fatalf("memo hash holds %d fields (err=%v), want 3 — one per key", n, err)
	}
}

// TestBatchSample_SharedInputReadConcurrently：一次列出供给每个读取它的
// key，这些 key 的 loader 同时运行。Read* 会把它获取到的 body 存在传给
// 它的 ListResult 上，所以每个 loader 必须拿到自己的一份副本。用 -race
// 运行：没有这些副本，这个测试就是共享的 Entries 上的一次数据竞争。
func TestBatchSample_SharedInputReadConcurrently(t *testing.T) {
	c, store, ctx := newMemClient(t)
	for i := 0; i < 5; i++ {
		writeDelta(t, c, store, "_common/c1/profile", "/", MergeTypeRFC7396, fmt.Sprintf(`{"k%d":%d}`, i, i))
	}

	tenants := []string{"A", "B", "C", "D", "E", "F", "G", "H"}
	keys := make([][2]string, len(tenants))
	for i, tenant := range tenants {
		keys[i] = [2]string{tenant, "c1"}
	}
	// 把每个 loader 都拦住，直到它们全部启动，这样它们会同时读取共享的那次
	// 列出（8 个 loader 在 Batch 的上限 10 之内）。
	var started sync.WaitGroup
	started.Add(len(keys))
	gate := make(chan struct{})
	go func() { started.Wait(); close(gate) }()

	shared := NewSampler("shared",
		func(k [2]string) []string { return []string{"_common/" + k[1] + "/profile"} },
		func(ctx context.Context, _ [2]string, in []*ListResult) (int, error) {
			started.Done()
			select {
			case <-gate:
			case <-time.After(5 * time.Second):
				return 0, errors.New("loaders did not all start")
			}
			doc, err := ReadMap(ctx, in[0])
			return len(doc), err
		})
	for k, r := range shared.Batch(ctx, c, keys) {
		if r.Err != nil || r.Value != 5 {
			t.Errorf("key %v = %+v, want 5 fields", k, r)
		}
	}
}

// TestBatchSample_LoaderPanicIsThatKeysError：loader 运行在 Batch 启动的
// goroutine 上，调用方的 recover 够不到那里。那里的 panic 必须作为该 key
// 的错误返回：它不会终止进程，不会让其他 key 失败，也绝不会被缓存。
func TestBatchSample_LoaderPanicIsThatKeysError(t *testing.T) {
	c, _, ctx := newMemClient(t)
	var runs atomic.Int32
	s := NewSampler("panics", oneCatalog, func(_ context.Context, key string, _ []*ListResult) (string, error) {
		if key == "bad" {
			runs.Add(1)
			panic("boom")
		}
		return "ok:" + key, nil
	})
	for range 2 {
		out := s.Batch(ctx, c, []string{"good", "bad"})
		if r := out["good"]; r == nil || r.Err != nil || r.Value != "ok:good" {
			t.Errorf("good = %+v", r)
		}
		if r := out["bad"]; r == nil || r.Err == nil || !strings.Contains(r.Err.Error(), "panicked: boom") {
			t.Errorf("bad = %+v, want the panic as an error", r)
		}
	}
	if got := runs.Load(); got != 2 {
		t.Errorf("the panicking loader ran %d times, want 2 (a failure is never cached)", got)
	}
}

type explosive struct{}

func (explosive) MarshalJSON() ([]byte, error) { panic("marshal boom") }

// TestSamplePanicOutsideTheLoaderIsAnError：工作 goroutine 还会运行值
// 自己的 JSON 方法；那里的 panic 同样是该 key 的错误。
func TestSamplePanicOutsideTheLoaderIsAnError(t *testing.T) {
	c, _, ctx := newMemClient(t)
	s := NewSampler("explosive", oneCatalog, func(context.Context, string, []*ListResult) (explosive, error) {
		return explosive{}, nil
	})
	if _, err := s.Sample(ctx, c, "users"); err == nil || !strings.Contains(err.Error(), "panicked: marshal boom") {
		t.Fatalf("err = %v, want the panic as an error", err)
	}
}

// TestSampleWaiterSurvivesLeadersCancellation：同一个 key 的并发调用方
// 共用一次 loader 运行，这次运行使用第一个调用方的 context。那个调用方
// 离开后，其他调用方仍然必须拿到值——即使它是带着自己的原因离开的
// （context.WithCancelCause）也一样；经由 net/http 读取的 loader 会把这个
// 原因而不是 context.Canceled 作为自己的错误返回。
func TestSampleWaiterSurvivesLeadersCancellation(t *testing.T) {
	for name, reason := range map[string]error{
		"a plain cancellation":             nil,
		"a cancellation with its own word": errors.New("the leader's client went away"),
	} {
		t.Run(name, func(t *testing.T) {
			c, _, ctx := newMemClient(t)
			entered := make(chan struct{})
			var once sync.Once
			s := NewSampler("leader-leaves", oneCatalog, func(lctx context.Context, _ string, _ []*ListResult) (int, error) {
				once.Do(func() { close(entered) })
				select {
				case <-lctx.Done():
					return 0, context.Cause(lctx)
				case <-time.After(100 * time.Millisecond):
					return 7, nil
				}
			})
			leaderCtx, cancel := context.WithCancelCause(ctx)
			var wg sync.WaitGroup
			wg.Go(func() { _, _ = s.Sample(leaderCtx, c, "users") })
			<-entered
			var (
				got int
				err error
			)
			wg.Go(func() { got, err = s.Sample(ctx, c, "users") })
			time.Sleep(20 * time.Millisecond) // 让第二个调用方加入；要是没加入，它就自己运行 loader
			cancel(reason)
			wg.Wait()
			if got != 7 || err != nil {
				t.Fatalf("second caller got (%d, %v), want (7, nil)", got, err)
			}
		})
	}
}

// TestSampleLoaderErrorIsReturnedAndNotCached：调用方拿到的是 loader
// 自己的错误（errors.Is 可用），派生值缓存里什么都不写，下一次调用会
// 再次运行 loader。
func TestSampleLoaderErrorIsReturnedAndNotCached(t *testing.T) {
	c, _, ctx := newMemClient(t)
	sentinel := errors.New("db down")
	var runs atomic.Int64
	s := NewSampler("flaky", oneCatalog, func(context.Context, string, []*ListResult) (int, error) {
		if runs.Add(1) == 1 {
			return 0, sentinel
		}
		return 42, nil
	})

	if _, err := s.Sample(ctx, c, "users"); !errors.Is(err, sentinel) {
		t.Fatalf("first Sample: err = %v, want the loader's sentinel", err)
	}
	if n, _ := c.sampleRdb.Exists(ctx, c.idx.SampleKey("flaky")).Result(); n != 0 {
		t.Fatal("a failed loader must not leave a memo entry")
	}
	if v, err := s.Sample(ctx, c, "users"); err != nil || v != 42 || runs.Load() != 2 {
		t.Fatalf("second Sample: v=%d err=%v runs=%d, want 42 after a rerun", v, err, runs.Load())
	}
	// 字符串 key 的字段是 JSON 字符串。
	if ok, _ := c.sampleRdb.HExists(ctx, c.idx.SampleKey("flaky"), `"users"`).Result(); !ok {
		t.Fatal(`memo field "users" (JSON string) missing`)
	}
}

// TestBatchSample_ErrorsArePerKey：一个 key 失败——这里是它的 loader
// 失败——不影响其他 key 的结果。
func TestBatchSample_ErrorsArePerKey(t *testing.T) {
	c, _, ctx := newMemClient(t)
	sentinel := errors.New("bad company")
	s := NewSampler("per-key", oneCatalog, func(_ context.Context, key string, _ []*ListResult) (string, error) {
		if key == "bad" {
			return "", sentinel
		}
		return "ok:" + key, nil
	})
	out := s.Batch(ctx, c, []string{"good", "bad", ""})
	if r := out["good"]; r == nil || r.Err != nil || r.Value != "ok:good" {
		t.Errorf("good = %+v", r)
	}
	if r := out["bad"]; r == nil || !errors.Is(r.Err, sentinel) {
		t.Errorf("bad = %+v, want the loader's error", r)
	}
	if r := out[""]; r == nil || r.Err == nil {
		t.Errorf("empty key = %+v, want a key error", r)
	}
}

// RemoveDelta 对派生状态——快照和已缓存的派生值——做了什么，在这里对着
// Redis 端到端地固定下来。被移除的写入是 catalog 最新的那次时，结果是
// 精确的；坏 delta 实际上也就是这种情形：越过它什么都算不出来。对一次
// 读起来没问题的较旧写入，结果并不精确，这些测试也如实这样说。

// TestSampleAfterRemoval：只要输入的最新 tsSeq 没变，就返回已缓存的
// 派生值。移除最新的写入会改变它，派生值随之重新计算。移除较旧的写入
// 则不会：带着那次写入算出的派生值会一直被返回，直到这个 catalog 的
// 下一次写入。
func TestSampleAfterRemoval(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"a":1}`)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"b":2}`)

	var runs atomic.Int64
	sampler := NewSampler("views", oneCatalog,
		func(context.Context, string, []*ListResult) (int, error) { return int(runs.Add(1)), nil })
	sample := func(want int, when string) {
		t.Helper()
		if v, err := sampler.Sample(ctx, c, "users"); err != nil || v != want {
			t.Fatalf("Sample %s: v=%d err=%v, want %d", when, v, err, want)
		}
	}
	remove := func(i int) {
		t.Helper()
		list := c.List(ctx, "users")
		if removed, err := c.RemoveDelta(ctx, "users", list.Entries[i].TsSeq.String()); err != nil || !removed {
			t.Fatalf("RemoveDelta: removed=%v err=%v", removed, err)
		}
	}
	sample(1, "first")

	remove(1) // 最新的那个
	sample(2, "after the newest write was removed (recompute)")
	sample(2, "again (cached)")

	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"c":3}`)
	sample(3, "after a write (recompute)")

	remove(0) // 较旧的一个：最新的 tsSeq 不变
	sample(3, "after an older write was removed (still the cached value)")
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"d":4}`)
	sample(4, "after the next write (recompute)")
}

// TestSampleForeignEntryRejected：不管派生值缓存的字段里放着什么——
// 另一个版本的条目，或者根本不是条目的东西——都会被重新计算的结果覆盖，
// 绝不会被返回。
func TestSampleForeignEntryRejected(t *testing.T) {
	c, store, ctx := newMemClient(t)
	writeDelta(t, c, store, "users", "/", MergeTypeReplace, `{"n":1}`)

	for name, planted := range map[string]string{
		"other version": `{"v":"users@1_1","d":111}`,
		"no version":    `{"d":111}`,
		"not an entry":  `[12.5,1700,"0",111]`,
		"not json":      `garbage`,
	} {
		if err := c.sampleRdb.HSet(ctx, c.idx.SampleKey("views"), `"users"`, planted).Err(); err != nil {
			t.Fatalf("%s: plant entry: %v", name, err)
		}
		var runs atomic.Int64
		sampler := NewSampler("views", oneCatalog,
			func(context.Context, string, []*ListResult) (int, error) { runs.Add(1); return 222, nil })
		if v, err := sampler.Sample(ctx, c, "users"); err != nil || v != 222 || runs.Load() != 1 {
			t.Fatalf("%s: Sample: v=%d err=%v runs=%d, want recomputed 222", name, v, err, runs.Load())
		}
	}
}

// TestSampleEmptyCatalogCachesOnce：一个仍然为空的 catalog 的派生值是
// 正当的、可缓存的值——loader 必须只运行一次，而不是每次调用都运行。
func TestSampleEmptyCatalogCachesOnce(t *testing.T) {
	c, _, ctx := newMemClient(t)

	var runs atomic.Int32
	sampler := NewSampler("empty-ind", oneCatalog, func(context.Context, string, []*ListResult) (string, error) {
		runs.Add(1)
		return "empty-result", nil
	})

	for i := 0; i < 3; i++ {
		v, err := sampler.Sample(ctx, c, "no-such-catalog")
		if err != nil || v != "empty-result" {
			t.Fatalf("Sample #%d: v=%q err=%v", i, v, err)
		}
	}
	if n := runs.Load(); n != 1 {
		t.Fatalf("loader ran %d times for an unchanged empty catalog, want 1", n)
	}
}

// TestCacheTier 模拟预期的分离部署，并固定那些决定 allkeys-lru 缓存层
// 能否自行限制大小的淘汰特性：
//
//   - 索引 Redis（DB 13）：权威数据，必须持久保存。
//   - 缓存 Redis（DB 14）：快照/delta 的字节缓存（storage/cached），以及
//     派生值缓存（WithSampleCacheRedis）——两者都可以重建。
//
// 这两种缓存在 allkeys-lru 下表现不同，测试对此做了断言：
//   - 快照字节缓存：每个对象一个带 TTL 的 STRING → TTL > 0，所以它按键
//     过期和淘汰（对 LRU 友好，能自行限制大小）。
//   - 派生值缓存：每个 indicator 一个 HASH，键上没有 TTL → TTL == -1。
//     热的 hash 抗拒 LRU，并且每个派生值 key 一个字段地永远增长；要用别的
//     办法限制它的大小。
//
// 无破坏性：使用唯一的前缀加有针对性的清理，绝不 FlushDB。
func TestCacheTier(t *testing.T) {
	idx := redisTestDB(t, 13)   // 索引层
	cache := redisTestDB(t, 14) // 缓存层
	prefix := testPrefix(t)
	snapNS := prefix + "|snaps" // cached.Wrap 的命名空间 → 键是 lake3:c:<snapNS>:*
	cleanupKeys(t, idx, prefix+":*", "lake3:c:"+snapNS+":*")
	cleanupKeys(t, cache, prefix+":*", "lake3:c:"+snapNS+":*")

	ctx := context.Background()

	// 快照字节缓存 → 缓存层（DB 14）：一次快照保存就是经由 storage/cached
	// 包装器的一次 Put，它的写穿会用一个带 TTL、以对象路径为键的 string
	// 预热这一层。
	store := mem.New()
	wrapped := cached.Wrap(snapNS, store.Bucket("snaps"), cached.NewRedisCache(cache, time.Hour))
	snapPath := "ab/cd/100.snap"
	if err := wrapped.Put(ctx, snapPath, []byte(`{"a":1}`)); err != nil {
		t.Fatalf("snap Put: %v", err)
	}

	// 派生值缓存 → 缓存层（DB 14），经由 WithSampleCacheRedis。
	c := testClient(prefix, idx, memResolver(), WithSampleCacheRedis(cache))
	daily := NewSampler("daily", oneCatalog, func(context.Context, string, []*ListResult) (int, error) { return 42, nil })
	if _, err := daily.Sample(ctx, c, "users"); err != nil {
		t.Fatalf("Sample: %v", err)
	}

	snapKey := "lake3:c:" + snapNS + ":" + snapPath
	memoKey := c.idx.SampleKey("daily")

	// 两者都落在缓存层（DB 14）上……
	if n, _ := cache.Exists(ctx, snapKey).Result(); n != 1 {
		t.Fatalf("snap byte cache missing on cache tier (DB14): %s", snapKey)
	}
	if n, _ := cache.Exists(ctx, memoKey).Result(); n != 1 {
		t.Fatalf("sample memo missing on cache tier (DB14): %s", memoKey)
	}
	// ……并且绝不会漏到权威的索引层（DB 13）上。
	if n, _ := idx.Exists(ctx, snapKey, memoKey).Result(); n != 0 {
		t.Fatalf("cache data leaked onto the index tier (DB13): %d of 2 keys present", n)
	}

	// 决定一个 allkeys-lru 层成败的淘汰契约：快照字节带有按键的 TTL；
	// 派生值缓存的 hash 没有。
	if ttl, _ := cache.TTL(ctx, snapKey).Result(); ttl <= 0 {
		t.Errorf("snap byte cache TTL = %v, want > 0 (per-key expiry, LRU-friendly)", ttl)
	}
	if ttl, _ := cache.TTL(ctx, memoKey).Result(); ttl >= 0 {
		t.Errorf("sample memo TTL = %v, want < 0 (no expiry — resists LRU, grows unbounded)", ttl)
	}
}

// TestBatchSample_ACancelledBatchStartsNoMoreLoaders：Batch 一次运行十个
// loader。它的 context 一旦结束，就不再启动新的 loader：剩下的 key 得到
// context 的错误，等已在运行的 loader 返回时，这次调用也就返回。
func TestBatchSample_ACancelledBatchStartsNoMoreLoaders(t *testing.T) {
	c, store, _ := newMemClient(t)
	var keys []string
	for i := 0; i < 40; i++ {
		keys = append(keys, fmt.Sprintf("c%d", i))
		writeDelta(t, c, store, keys[i], "/", MergeTypeReplace, `{"n":1}`)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var started atomic.Int64
	running := make(chan struct{}, len(keys))
	slow := NewSampler("slow", oneCatalog, func(ctx context.Context, _ string, _ []*ListResult) (int, error) {
		started.Add(1)
		running <- struct{}{}
		<-ctx.Done() // 一个被要求结束时就结束的 loader
		return 0, ctx.Err()
	})
	go func() {
		for i := 0; i < 10; i++ {
			<-running // 前十个已在进行中
		}
		cancel()
	}()

	out := slow.Batch(ctx, c, keys)
	if got := started.Load(); got != 10 {
		t.Errorf("%d loaders were started, want the 10 that ran before the cancellation", got)
	}
	if len(out) != len(keys) {
		t.Fatalf("%d results, want %d", len(out), len(keys))
	}
	for key, r := range out {
		if !errors.Is(r.Err, context.Canceled) {
			t.Errorf("key %s: %v, want the context's error", key, r.Err)
		}
	}
}
