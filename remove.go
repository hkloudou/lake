package lake

import (
	"context"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/utils"
)

// RemoveDelta 是运维人员对付坏 delta 的应急出口——坏 delta 的 body 无法
// 合并，因此让这个 catalog 的每次读取都失败。合并错误里写出它的 tsSeq
// （"{timestamp}_{seqid}"），正是为了这个调用。只移除索引条目；body 对象
// 留着。返回是否移除了一个条目。
//
// 它就是为此而设的，在这种情况下它是精确的：只要一个 delta 让每次读取都
// 失败，就没有任何快照、任何缓存的派生值能包含它。
//
// 它不是用来撤回一次读得好好的写入的办法。已经吸收了这次写入的快照会
// 保留它。而且当这次写入不是 catalog 最新的写入时，一次列出了它的进行中
// 的读取仍然可以保存一个带着它的快照，用它算出的缓存派生值也会一直被
// 返回，直到 catalog 的下一次写入：没有任何东西把 catalog 标记为已变更。
// 移除最新的写入是精确的：这样一次读取的快照会被拒绝，派生值会重新计算。
//
// 这次写入的 handle 可以再次提交它：条目一旦没了，用那个 handle 做的
// WriteNotify 就是一次新的写入。
//
// 破坏性操作：被移除的写入会从今后的每次读取中消失。
func (c *Client) RemoveDelta(ctx context.Context, catalog, tsSeq string) (bool, error) {
	c.emitEvent(catalog, "RemoveDelta", map[string]any{"tsSeq": tsSeq})
	if err := utils.ValidateCatalog(catalog); err != nil {
		return false, err
	}
	id, err := index.ParseTimeSeqID(tsSeq)
	if err != nil {
		return false, err
	}
	return c.idx.RemoveDelta(ctx, catalog, id)
}
