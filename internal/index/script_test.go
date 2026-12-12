package index

import (
	"testing"
)

// TestScriptDispatchSurvivesScriptFlush：单次调用的脚本靠 Script.Run 内置的
// EVAL 回退，从冷的脚本缓存中恢复。
func TestScriptDispatchSurvivesScriptFlush(t *testing.T) {
	x, ctx := scriptFlushRedis(t)
	tsSeq, err := x.Notify(ctx, "users", "oss://b/x.dat")
	if err != nil {
		t.Fatalf("Notify on cold script cache: %v", err)
	}
	if err := x.rdb.ScriptFlush(ctx).Err(); err != nil {
		t.Fatalf("SCRIPT FLUSH: %v", err)
	}
	l := x.List(ctx, "users")
	if l.Err != nil {
		t.Fatalf("List on cold script cache: %v", l.Err)
	}
	if l.Snap != nil || len(l.Deltas) != 1 || l.Deltas[0].TsSeq != tsSeq {
		t.Fatalf("List: got snap=%v deltas=%+v, want the one notified delta", l.Snap, l.Deltas)
	}
}

// TestBatchListSurvivesScriptFlush：pipeline 里的 EVALSHA 自己无法回退到
// EVAL（错误要到 Exec 时才浮现），所以 BatchList 自带重试——这里针对一个
// 刚被 flush 的脚本缓存来检验它。
func TestBatchListSurvivesScriptFlush(t *testing.T) {
	x, ctx := scriptFlushRedis(t)
	if _, err := x.Notify(ctx, "users", "oss://b/x.dat"); err != nil {
		t.Fatalf("Notify: %v", err)
	}
	if err := x.rdb.ScriptFlush(ctx).Err(); err != nil {
		t.Fatalf("SCRIPT FLUSH: %v", err)
	}
	out := x.BatchList(ctx, []string{"users", "empty-cat"})
	for cat, l := range out {
		if l.Err != nil {
			t.Fatalf("BatchList[%s] on cold script cache: %v", cat, l.Err)
		}
	}
	if got := len(out["users"].Deltas); got != 1 {
		t.Fatalf("BatchList[users]: got %d deltas, want 1", got)
	}
	if got := len(out["empty-cat"].Deltas); got != 0 {
		t.Fatalf("BatchList[empty-cat]: got %d deltas, want 0", got)
	}
}
