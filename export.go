package lake

import "github.com/hkloudou/lake/v3/internal/index"

// MergeType 决定一次写入如何合并进已有文档。这些数字随每次写入一起保存，
// 所以永远不会变。
type MergeType = index.MergeType

const (
	MergeTypeReplace = index.MergeTypeReplace // = 1：直接设置字段
	MergeTypeRFC7396 = index.MergeTypeRFC7396 // = 2：JSON Merge Patch
)

// SnapInfo 记录一个 catalog 最新的快照点。快照对象位于 info.URI
// （provider://bucket/path）。
type SnapInfo = index.SnapInfo

// TimeSeqID 是 Lake 打在每次写入上的 (timestamp, seqid) 对。
type TimeSeqID = index.TimeSeqID
