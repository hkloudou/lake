package lake

import (
	"context"
	"testing"
)

// TestDeleteCatalog 固定删除的约定：索引状态没有了；删除之前缓存的派生值
// 不会被返回（它的版本不再匹配，会被重新计算）；删除之前算出的快照不能在
// 删除之后落地；catalog 立刻又可以从空开始写入。
func TestDeleteCatalog(t *testing.T) {
	c, store, ctx := newMemClient(t, WithSnapTarget("mem", "snaps"))
	write := func(body string) { writeDelta(t, c, store, "users", "/", MergeTypeReplace, body) }

	if existed, err := c.DeleteCatalog(ctx, "users"); err != nil || existed {
		t.Fatalf("delete of a missing catalog: existed=%v err=%v, want false/nil", existed, err)
	}

	write(`{"a":1}`)
	if _, err := ReadString(ctx, c.List(ctx, "users")); err != nil {
		t.Fatal(err)
	}
	runs := 0
	// 用 Exist，而不是 len(Entries)：上面那次读取可能已经给 catalog 生成了
	// 快照，这会清空 Entries，但不改变实际存在的内容。
	sampler := NewSampler("cnt", oneCatalog, func(_ context.Context, _ string, in []*ListResult) (int, error) {
		runs++
		if in[0].Exist() {
			return 1, nil
		}
		return 0, nil
	})
	if v, err := sampler.Sample(ctx, c, "users"); err != nil || v != 1 {
		t.Fatalf("sample = %d/%v, want 1", v, err)
	}
	if !waitFor(func() bool { s, _ := liveSnap(ctx, c, "users"); return s != nil }) {
		t.Fatal("snapshot not persisted")
	}

	// 一次读取在删除之前列出；它的快照保存在删除之后才到达。
	stale := c.List(ctx, "users")
	write(`{"a":2}`)
	stale2 := c.List(ctx, "users")

	if existed, err := c.DeleteCatalog(ctx, "users"); err != nil || !existed {
		t.Fatalf("DeleteCatalog: existed=%v err=%v, want true/nil", existed, err)
	}
	if _, err := c.saveSnapshot(ctx, "users", "", stale2.Entries[len(stale2.Entries)-1].TsSeq, []byte(`{"a":2}`)); err != nil {
		t.Fatalf("stale saveSnapshot: %v", err)
	}
	_ = stale

	list := c.List(ctx, "users")
	if list.Err != nil || list.Exist() {
		t.Fatalf("after delete: err=%v exist=%v, want empty", list.Err, list.Exist())
	}
	if got, _ := ReadString(ctx, list); got != "{}" {
		t.Fatalf("read after delete = %q, want {}", got)
	}
	if v, err := sampler.Sample(ctx, c, "users"); err != nil || v != 0 || runs != 2 {
		t.Fatalf("sample after delete = %d/%v (runs=%d), want 0 recomputed", v, err, runs)
	}

	// 又可以从空开始写入，而且过期的快照仍然不能落地：新的写入有自己的 tsSeq，
	// 比之前的任何一个都晚。
	write(`{"b":3}`)
	if _, err := c.saveSnapshot(ctx, "users", "", stale2.Entries[len(stale2.Entries)-1].TsSeq, []byte(`{"a":2}`)); err != nil {
		t.Fatalf("stale saveSnapshot: %v", err)
	}
	again := c.List(ctx, "users")
	if again.Err != nil || again.LatestSnap != nil || len(again.Entries) != 1 || again.Entries[0].TsSeq.Score() <= stale2.LastUpdated() {
		t.Fatalf("after re-write: %+v; want one write later than %v and no snapshot", again, stale2.LastUpdated())
	}
	if got, err := ReadString(ctx, again); err != nil || got != `{"b":3}` {
		t.Fatalf("read after re-write = %q/%v", got, err)
	}
}
