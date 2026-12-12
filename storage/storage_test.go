package storage

import "testing"

// Kind.String 必须穷尽，并且每个值的结果都唯一：客户端按 kind 记住 storage，
// 日志和错误也会打印它，所以以后新增的 Kind 绝不能和已有的标签重名。这个测试
// 守住这条不变量，防止将来的重构把 String() 又改回不穷尽的形式。
func TestKindStringExhaustiveAndUnique(t *testing.T) {
	seen := map[string]Kind{}
	for k := Kind(0); k < 8; k++ {
		s := k.String()
		if s == "" {
			t.Errorf("Kind(%d).String() is empty", k)
		}
		if prev, dup := seen[s]; dup {
			t.Errorf("Kind(%d) and Kind(%d) both stringify to %q", prev, k, s)
		}
		seen[s] = k
	}
	if Delta.String() != "delta" || Snap.String() != "snap" {
		t.Errorf("labels: Delta=%q Snap=%q, want delta/snap", Delta, Snap)
	}
}
