package index

import (
	"testing"
)

// TestParseTimeSeqID：只接受 String 输出的文本，且在一次写入可能拥有的范围
// 之内，别的一概不接受。数字的其他写法都不得指向一个条目：RemoveDelta 按
// 它返回的值来删除。
func TestParseTimeSeqID(t *testing.T) {
	for in, want := range map[string]TimeSeqID{
		"1700000000_1":      {1700000000, 1},
		"1700000000_123":    {1700000000, 123},
		"1700000000_999999": {1700000000, 999999},
		"8589934591_999999": {MaxTimestamp, 999999}, // score 能承载的最后一秒
	} {
		got, err := ParseTimeSeqID(in)
		if err != nil || got != want || got.String() != in {
			t.Errorf("ParseTimeSeqID(%q) = %v, %v; want %v, and the same text back", in, got, err, want)
		}
	}
	for _, bad := range []string{
		"", "invalid", "1700000000", "1700000000_", "_123", "abc_123", "1700000000_abc", "1700000000_1_1",
		"1700000000.000123",   // 是 score，不是 tsSeq
		"1700000000_0", "0_0", // 没有哪次写入的 seq 是 0
		"1700000000_01", "1700000000_001", "01700000000_123", "001700000000_123", // 前导零
		"1700000000_1000000", "1700000000_1234567", "1700000000_12345678", "1700000000_9999999", // 超出 seq 的范围
		"8589934592_1", "99999999999_1", // 超过 MaxTimestamp，在那里相邻的 seq 会共用一个 score
		"-1_1", "1700000000_-1", "+1700000000_1", // 正负号
		"1.7e9_123", "1.7E9_123", "1700000000_1e2", // 指数
		" 1700000000_1", "1700000000_1 ", // 空格
	} {
		if got, err := ParseTimeSeqID(bad); err == nil {
			t.Errorf("ParseTimeSeqID(%q) = %v, want an error", bad, got)
		}
	}
}

// TestTimeSeqIDOfScore：快照记录只以 score 的形式保存它的截止点，所以从
// score 往回换算必须对每个 seq 都给出精确的那个对——在编码允许的最后一秒
// 也是如此，那里两个相邻的 score 只相隔一个 float64 步长多一点。
func TestTimeSeqIDOfScore(t *testing.T) {
	for _, ts := range []int64{1, 1700000000, 1<<32 - 1, 1 << 32, MaxTimestamp - 1, MaxTimestamp} {
		for seq := int64(1); seq <= 999999; seq++ {
			id := TimeSeqID{Timestamp: ts, SeqID: seq}
			if got := TimeSeqIDOfScore(id.Score()); got != id {
				t.Fatalf("TimeSeqIDOfScore(%v.Score()) = %v", id, got)
			}
		}
	}
	if got := TimeSeqIDOfScore(0); got != (TimeSeqID{}) {
		t.Errorf("TimeSeqIDOfScore(0) = %v, want the zero tsSeq", got)
	}
}
