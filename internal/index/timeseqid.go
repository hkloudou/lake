package index

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// TimeSeqID 是一个（Unix 秒时间戳，秒内 seqid）对。这个对被编码为 Redis
// ZSet 的 score（timestamp + seqid/1e6，6 位小数精度）。
type TimeSeqID struct {
	Timestamp int64 // Unix 秒
	SeqID     int64 // 该秒内的 1..999999；0 只出现在零值里，即“没有写入”
}

// Score 返回用作 Redis ZADD score 的浮点数。
// 例如：ts=1700000000, seqid=123 → 1700000000.000123。
//
// 它是 notifyScript 所算的 score（ts + seq/1e6）在 Go 这边的镜像。两者
// 必须保持逐位相同：记录快照和移除 delta 用的都是这里算出的 score。
// TestNotifyScoreConsistency 在真实的 Redis 上固定这种一致。
func (t TimeSeqID) Score() float64 {
	return float64(t.Timestamp) + float64(t.SeqID)/1000000.0
}

// TimeSeqIDOfScore 是 Score 的逆运算：一个 score 所代表的那个对。在
// MaxTimestamp 以内，两个相邻的 seqid 相隔不止一个 float64 步长，所以离
// score 小数部分最近的 seqid 就是生成它的那个。
func TimeSeqIDOfScore(score float64) TimeSeqID {
	ts := int64(score)
	return TimeSeqID{Timestamp: ts, SeqID: int64(math.Round((score - float64(ts)) * 1000000))}
}

// String 输出为 "{timestamp}_{seqid}"，即落盘的文件名形式。
func (t TimeSeqID) String() string {
	return fmt.Sprintf("%d_%d", t.Timestamp, t.SeqID)
}

// MaxTimestamp 是 score 编码在不丢失 seqid 区分度的前提下能承载的最大 Unix
// 秒时间戳：2^33-1（约 2242 年）。从 2^33 起，float64 的 ULP 超过 1e-6，
// 一秒内相邻的 seqid 会坍缩成同一个 double——delta 之间可能共用一个 score
// （合并顺序退化为按 member 的字典序），或者与快照的截止点共用一个 score
// （listScript 那个下界为开的范围查询就会让每次读取都看不到它们）。notify
// 分配器（script.go 里的 notifyScript）里必须始终保持同样的上界。
const MaxTimestamp = 1<<33 - 1 // 8589934591

// ParseTimeSeqID 解析 "{timestamp}_{seqid}"——恰好是 String 为一次写入可能
// 拥有的 tsSeq 输出的文本：timestamp 为 1..MaxTimestamp，seqid 为
// 1..999999。其他任何输入都是错误，所以数字的其他写法（前导零、正负号、
// 指数）都不能指向一个条目。
func ParseTimeSeqID(s string) (TimeSeqID, error) {
	tsPart, seqPart, _ := strings.Cut(s, "_")
	ts, _ := strconv.ParseInt(tsPart, 10, 64)
	seq, _ := strconv.ParseInt(seqPart, 10, 64)
	t := TimeSeqID{Timestamp: ts, SeqID: seq}
	if t.String() != s || ts < 1 || ts > MaxTimestamp || seq < 1 || seq > 999999 {
		return TimeSeqID{}, fmt.Errorf("invalid tsSeq %q (want {timestamp}_{seqid}: timestamp 1..%d, seqid 1..999999)", s, int64(MaxTimestamp))
	}
	return t, nil
}
