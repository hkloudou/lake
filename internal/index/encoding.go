package index

import (
	"fmt"

	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/internal/utils"
)

// MergeType 决定一次写入如何合并进已有文档。这些数字会被保存——保存在每个
// delta 对象的元数据里——所以它们是固定的：新类型取下一个数字，任何数字都
// 永远不会重新编号或重用。
type MergeType int

const (
	MergeTypeReplace MergeType = 1 // 直接设置字段
	MergeTypeRFC7396 MergeType = 2 // JSON Merge Patch
)

// decodeEntry 读取 catalog 两个 zset 中的一个 member。两个 zset 存的是
// 同一种东西：一个对象的 URI，以一个 tsSeq 为 score——在 delta 日志
// "lake3:d:{catalog}" 里是这次写入自己的 tsSeq，在快照 "lake3:s:{catalog}"
// 里是快照截止的那个 tsSeq。关于一次写入或一个快照，索引里再没有别的东西。
//
// 不是 provider://bucket/path 的 member 是一个错误，于是它所在 catalog 的
// 读取会失败：它绝不会被跳过，而一条这样的当前快照记录也绝不会被当作
// “没有快照”。
//
// 已知并接受：只检查 member，不检查 score 是不是一个合法的 tsSeq。score 只
// 由 Lake 自己的脚本写入，总在范围之内；检查 member，是因为早期版本在同样
// 的键里存过另一种格式。Lake 之外写进索引的记录不在防范之列：索引是可信
// 的。那样一条记录解出的 tsSeq 可能是 RemoveDelta 不接受的（比如 seqid 为
// 0），要移除它只能直接对 Redis 用 ZREM。
func decodeEntry(member string, score float64) (TimeSeqID, error) {
	provider, bucket, _, err := objkey.ParseURI(member)
	if err == nil {
		err = utils.ValidateStorageProvider(provider)
	}
	if err == nil {
		err = utils.ValidateStorageBucket(bucket)
	}
	if err != nil {
		return TimeSeqID{}, fmt.Errorf("invalid index entry %q: %w", member, err)
	}
	return TimeSeqIDOfScore(score), nil
}
