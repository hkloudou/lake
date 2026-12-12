package lake

import (
	"context"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/utils"
)

// ListResult 是 catalog 在读取这一侧的视图：最新的快照（如果有）和它
// 之后的 delta，是原子地观察到的。条目从索引得到它的 TsSeq 和 URI；
// Read* 调用会获取对象，并把对象里的东西——Path、MergeType、Body——
// 存到 Entries 上，所以同一个 ListResult 不能同时在几个 goroutine 里读取。
//
// 已知并接受：这些字段导出是为了给人看，不是给人改。一次读取把它们当作
// catalog 的状态。如果 Entries 或 LatestSnap 被改过，读取合并出的就是
// 一个从未存在过的文档——而且在有快照目标时，还会把它保存为 catalog 的
// 快照，之后的 Collect 就在它那里切割。没有任何东西检查这一点：调用方是
// 可信的（见 README 里的原则），要读别的东西，就重新列出一次。
type ListResult struct {
	client     *Client
	catalog    string
	LatestSnap *index.SnapInfo
	Entries    []index.DeltaInfo
	Err        error
}

// last 是这次列出观察到的最近一次变更的 tsSeq：最新的 delta，没有就是
// 快照的截止点，再没有就是零值 tsSeq "0_0"。它标识这次列出观察到的状态，
// Sampler 比较它来判断缓存的值是否仍是最新的。快照吸收 delta 不会改变
// 它；一次写入会改变它，移除最新的写入或删除 catalog 也会，因为任何
// tsSeq 都不会发放两次。移除一次不是最新的写入不会改变它：见
// RemoveDelta。
func (m ListResult) last() index.TimeSeqID {
	if n := len(m.Entries); n > 0 {
		return m.Entries[n-1].TsSeq
	}
	if m.LatestSnap != nil {
		return m.LatestSnap.StopTsSeq
	}
	return index.TimeSeqID{}
}

// LastUpdated 是最近一次可观察到的变更的 score；它的整数部分是那次变更
// 的 Unix 时间，以秒计。它就是 Sampler 为判断缓存的值是否仍是最新的而
// 比较的那个 tsSeq。
func (m ListResult) LastUpdated() float64 { return m.last().Score() }

// Exist 报告这个 catalog 是否有任何已保存的状态。
func (m ListResult) Exist() bool { return m.LatestSnap != nil || len(m.Entries) > 0 }

// List 在一次原子的 Redis 操作里读出 catalog 的当前快照和它之后的 delta
// （所以正在修剪已吸收条目的 Collect 永远不会和读取发生竞争）。
func (c *Client) List(ctx context.Context, catalog string) *ListResult {
	c.emitEvent(catalog, "List", nil)
	if err := utils.ValidateCatalog(catalog); err != nil {
		return &ListResult{client: c, catalog: catalog, Err: err}
	}
	return c.toListResult(catalog, c.idx.List(ctx, catalog))
}

// BatchList 在一次 pipeline 往返里对多个 catalog 运行 List。
func (c *Client) BatchList(ctx context.Context, catalogs []string) map[string]*ListResult {
	out := make(map[string]*ListResult, len(catalogs))
	valid := make([]string, 0, len(catalogs))
	for _, cat := range catalogs {
		if _, twice := out[cat]; twice {
			continue // 出现了两次：只列出一次，只发一个事件，只有一个条目
		}
		c.emitEvent(cat, "BatchList", nil)
		out[cat] = &ListResult{client: c, catalog: cat, Err: utils.ValidateCatalog(cat)}
		if out[cat].Err == nil {
			valid = append(valid, cat)
		}
	}
	for cat, l := range c.idx.BatchList(ctx, valid) {
		out[cat] = c.toListResult(cat, l)
	}
	return out
}

func (c *Client) toListResult(catalog string, l index.Listing) *ListResult {
	return &ListResult{client: c, catalog: catalog, LatestSnap: l.Snap, Entries: l.Deltas, Err: l.Err}
}
