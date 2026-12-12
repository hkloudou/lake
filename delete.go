package lake

import (
	"context"

	"github.com/hkloudou/lake/v3/internal/utils"
)

// DeleteCatalog 一步把一个 catalog 从索引里移除——它的 delta 日志和它的
// 快照记录。跨过这次删除的进行中的读取不能把 catalog 带回来：它的快照
// 截止于一次已经不在日志里的写入，会被拒绝。catalog 可以立刻从空文档
// 开始重新写入；它的新写入得到的 tsSeq 比它以前有过的任何一个都晚，所以
// 根据已删除的状态算出的东西不会被当成新状态的。返回这个 catalog 是否
// 有过任何索引状态。
//
// 存储里的对象留着，catalog 的缓存派生值也留着：下一次读取时它们不再
// 匹配，下一次计算时被覆盖。索引条目没了，就再没有东西指向这些对象，
// 所以 Collect 也找不到它们。
//
// 破坏性操作：对这个 catalog 的每次写入都会从今后的每次读取中消失。
func (c *Client) DeleteCatalog(ctx context.Context, catalog string) (bool, error) {
	c.emitEvent(catalog, "DeleteCatalog", nil)
	if err := utils.ValidateCatalog(catalog); err != nil {
		return false, err
	}
	return c.idx.DeleteCatalog(ctx, catalog)
}
