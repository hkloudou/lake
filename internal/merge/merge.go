// Package merge 把一个 catalog 的写入重放到一份基础文档上。写入有两种：
// Replace 把一个值放到某个路径上；RFC 7396 写入把一份 JSON Merge Patch
// 合并进那里已有的内容。
//
// 两种写入本身由 github.com/hkloudou/jpatch 来做，它们的语义以它为准：
// 文档从不被转成 Go 值，没有写入碰过的部分出来时和进去时逐字节相同，不管
// 要应用多少次写入，文档只读一遍。留在这里的是 Lake 自己的那一部分：写入
// 一个接一个地应用，出错时指明是哪一次写入。
package merge

import (
	"fmt"

	"github.com/hkloudou/jpatch"
	"github.com/hkloudou/lake/v3/internal/index"
)

// Merge 按顺序把 entries 应用到 baseData 上，返回合并后的文档。entries 的
// Body 必须已经填好。结果从不与任何 entry 的 Body 共享内存，所以调用方可以
// 修改结果，而这些 body 仍缓存在 ListResult 上。
//
// 写入一个接一个地应用，每一个都应用在前一个的结果上：合并补丁不能先合成
// 一个再一次应用，前一份里表示删除的 null 到了后一份面前只是一个会被换掉
// 的值。
//
// 没有写入时，baseData 原样返回，不看它。有写入时，baseData 会被整个检查
// 一遍，每个 body 也是：其中任何一个不是合法的 JSON，合并就失败，不会合并
// 出一份坏文档。
func Merge(baseData []byte, entries []index.DeltaInfo) ([]byte, error) {
	if len(entries) == 0 {
		return baseData, nil
	}
	doc, err := jpatch.Parse(baseData)
	if err != nil {
		return nil, fmt.Errorf("the document before these writes: %w", err)
	}
	for _, e := range entries {
		if len(e.Body) == 0 {
			return nil, fmt.Errorf("missing body data for delta entry: path=%s, tsSeq=%s", e.Path, e.TsSeq)
		}
		if err := apply(doc, e); err != nil {
			// 指明到底是哪个 delta 出了问题：一个无法应用的 body 会让这个 catalog
			// 的每次读取都失败，而 RemoveDelta 要的就是这个 tsSeq。
			return nil, fmt.Errorf("merge failed (path=%s tsSeq=%s uri=%s type=%d): %w",
				e.Path, e.TsSeq, e.URI, e.MergeType, err)
		}
	}
	return doc.Bytes(), nil
}

// apply 执行一次写入。Lake 的字段路径原样就是 jpatch 要的 JSON Pointer，
// 只有一处不同：Lake 用 "/" 指文档本身，JSON Pointer 用的是 ""，在那里 "/"
// 是名字为空串的那个成员。
func apply(doc *jpatch.Document, e index.DeltaInfo) error {
	path := e.Path
	if path == "/" {
		path = ""
	}
	switch e.MergeType {
	case index.MergeTypeReplace:
		return doc.Replace(path, e.Body)
	case index.MergeTypeRFC7396:
		return doc.MergePatch(path, e.Body)
	default:
		return fmt.Errorf("unknown merge type: %d", e.MergeType)
	}
}
