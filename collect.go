package lake

import (
	"context"
	"fmt"
	"time"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/utils"
	"github.com/hkloudou/lake/v3/storage"
)

// Keep 说明 Collectable 和 Collect 保留什么。零值就是默认值：最新的两个
// 快照，以及最近七天。
type Keep struct {
	// Snaps 是 catalog 最新的快照中保留多少个，不论它们多旧，连同其中最旧
	// 那个之后的每个 delta。它按截止点计数：两个快照截止于同一次写入、由
	// 两个进程保存到两个位置，是同一个快照存了两份，只计一次，两份都保留。
	// 小于 1 表示 DefaultKeepSnaps。
	Snaps int
	// Window 是从现在往回多长时间之内什么都不回收，“现在”以 Redis 的时钟
	// 为准：一分钟、一小时、一个月，按整秒计，向上取整。窗口之前最新的那个
	// 快照也保留：切割就在它那里进行，窗口内的内容也可以从它重放。小于一秒
	// 表示 DefaultKeepWindow，这涵盖了零值和裸数字（Window: 60 是六十纳秒，
	// 不是六十秒）。
	//
	// 窗口也是一次写入的 handle 还可以再次 notify 的时长：在条目被回收之后
	// 才到达的重试，会被提交为一次新的写入，而这次写入的对象已经不在了。
	// 窗口要设得比任何客户端的重试都久。
	Window time.Duration
}

const (
	DefaultKeepSnaps  = 2
	DefaultKeepWindow = 7 * 24 * time.Hour
)

// rule 是填上默认值之后的 k。
func (k Keep) rule() (snaps int, window time.Duration) {
	if snaps = k.Snaps; snaps < 1 {
		snaps = DefaultKeepSnaps
	}
	if window = k.Window; window < time.Second {
		window = DefaultKeepWindow
	}
	return snaps, window
}

// collectPage 是一轮读取、删除并修剪多少个索引条目。
const collectPage = 1000

// Collectable 是一个 catalog 不再需要的东西。
//
// 每个快照都是一条可以安全切割的线：它包含到它的截止点为止的每次写入，
// 所以读取 catalog 不需要它之前的任何东西。Line 是其中切下去之后还留有
// 足够内容的最后一条。它是同时满足下面两条的最新快照的截止点：
//
//   - 是第 Keep.Snaps 新的快照或更旧的快照，这样就有那么多个快照留下来，
//     不论它们多旧——按截止点计数，所以保存了两份的快照算一个；并且
//   - 早于 Keep.Window：它的截止点距现在超过一个窗口。
//
// 已失效的，是按 tsSeq 排在切割线之前的 delta 条目和快照记录，各自连同
// 它指向的对象。切割线所在的快照保留，它之后的每个 delta 也保留。所以
// 任何一次写入都不会丢，每个保留的快照仍然可以补到最新，窗口内的一切都
// 可以从一个比窗口更旧的快照重放出来。
//
// 快照数少于 Keep.Snaps 的 catalog 没有任何已失效的东西，窗口之前没有
// 快照的 catalog 也没有：旧 delta 一直保留，直到某个包含它们的快照旧到
// 越过窗口。
//
// 时间指 tsSeq 里的时间戳——delta 用它自己的，快照用它的截止点——“现在”
// 是 Redis 的时钟，tsSeq 就是 Redis 发放的。不向对象存储询问任何东西：
// 答案全在索引里。
//
// 这些列表一次读一页，每一页都按读它那一刻的切割线来读。Line 是第一页的
// 那条。如果 catalog 在此期间有写入并生成了快照，切割线会前移，后面的页
// 可能列出 Line 之后的条目。其中每一条在被列出时都已失效；Collect 对它
// 删除的每一页都重新判定。
type Collectable struct {
	Catalog string
	Snap    *SnapInfo   // 当前快照；没有时为 nil，此时没有任何东西已失效
	Line    TimeSeqID   // 切割线所在快照的截止点；不可能有东西已失效时为零值
	Deltas  []DeadDelta // 最旧的在前
	Snaps   []SnapInfo  // 被取代的快照，最旧的在前
}

// DeadDelta 是一次已提交、且已被当前快照吸收的写入：索引里的一个条目，
// 以及 URI 处的 body 对象。
type DeadDelta struct {
	TsSeq TimeSeqID
	URI   string
}

// Collected 是一次 Collect 做了什么。
type Collected struct {
	Deltas int // 移除的 delta 条目，每条都在它的对象删除之后才移除
	Snaps  int // 移除的快照记录，每条都在它的对象删除之后才移除
	Failed int // 没能删除的对象；指向它们的索引条目保留
}

// Collectable 列出 Collect 会为这个 catalog 删除什么，自己什么都不删。
// 什么算已失效，见 Collectable 类型。
func (c *Client) Collectable(ctx context.Context, catalog string, keep Keep) (*Collectable, error) {
	if err := utils.ValidateCatalog(catalog); err != nil {
		return nil, err
	}
	snaps, window := keep.rule()
	out := &Collectable{Catalog: catalog}
	err := eachDeadPage(ctx, catalog, snaps, window, c.idx.DeadSnaps, func(page index.Dead) error {
		if out.Snap == nil {
			out.Snap, out.Line = page.Snap, page.Line
		}
		for _, e := range page.Entries {
			out.Snaps = append(out.Snaps, SnapInfo{StopTsSeq: e.TsSeq, URI: e.URI})
		}
		return nil
	})
	if err != nil || out.Line == (TimeSeqID{}) {
		return out, err
	}
	err = eachDeadPage(ctx, catalog, snaps, window, c.idx.DeadDeltas, func(page index.Dead) error {
		for _, e := range page.Entries {
			out.Deltas = append(out.Deltas, DeadDelta{TsSeq: e.TsSeq, URI: e.URI})
		}
		return nil
	})
	return out, err
}

// deadPager 是 index.DeadSnaps 或 index.DeadDeltas。
type deadPager func(ctx context.Context, catalog string, keep int, window time.Duration, after float64, limit int) (index.Dead, error)

// eachDeadPage 把 next 找出的已失效内容一页接一页地交给 fn，直到有一页
// 没有读满为止。每一页都是一次独立的观察：读它时所依据的切割线，是那
// 一刻的切割线。
//
// 已知并接受，不是 bug：下一页从本页最后一个 score 之后开始，而两条快照
// 记录可以共用一个 score（同一个截止点，由两个进程保存到两个位置）。如果
// 一页正好在这两条之间结束，本次运行就到不了第二条。该保留的东西一样都
// 不会被删；那条记录只是以已失效的状态多留一阵子，下一次 Collect 从最低
// 的 score 开始，会把它删掉。delta 的 score 是唯一的，所以 delta 不会
// 这样被落下。要补上这个缺口，需要一个由 score 和 member 组成的游标，
// 或者让一页可以超出它的大小，而这只是为了一种情况：这样的一对记录恰好
// 跨在第 collectPage 个条目上；权衡之后没有采纳。
func eachDeadPage(ctx context.Context, catalog string, keep int, window time.Duration, next deadPager, fn func(index.Dead) error) error {
	for after := 0.0; ; {
		page, err := next(ctx, catalog, keep, window, after, collectPage)
		if err != nil {
			return err
		}
		if err := fn(page); err != nil {
			return err
		}
		if len(page.Entries) < collectPage {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		after = page.Entries[len(page.Entries)-1].Score
	}
}

// Collect 删除 Collectable 列出的东西：它是 Lake 从对象存储里删除任何
// 东西的唯一调用。
//
// 先删对象，后删它的索引条目，而且只在删除成功时才删条目。“对象不存在”
// 算成功——那正是想要的状态，也是一次运行被中断之后第二次运行会碰到的
// 情况。任何其他失败（没有权限、没有这个 bucket、后端不能删除）都会把
// 条目留在索引里，计入 Failed，并让 Collect 在处理完其余部分之后返回
// 一个错误。
//
// 它自己能防住的：
//   - 条目是和要保留的快照在同一个原子步骤里选出的，再按它们的确切内容
//     逐条移除，所以无论 catalog 在此期间发生什么，都不会碰到任何未失效
//     的写入，也不会碰到任何保留的快照。
//   - 一次进行中的读取，只要它列出的快照是切割线所在的那个或更新的，它
//     列出的一切就都还在：保留的最新几个中的任何一个，窗口内的任何一个，
//     以及窗口之前的最后一个。保留两个快照时，一次恰好在 catalog 的当前
//     快照发布之前列出 catalog 的读取是有保障的：它列出的是前一个快照。
//
// 它防不住的：一次读取仍在按一个比那更旧的快照获取对象。只保留一个快照
// 时，这是对一个最后一次写入早于窗口的 catalog 的读取，被一个新快照和
// 一次 Collect 赶上——窗口只有几分钟时，普通的一对重叠读取就是这样；
// 保留两个时，要两个新快照和一次 Collect 才会发生。那次读取以错误失败，
// 绝不会返回 catalog 的一部分，下一次读取会成功。窗口短，就至少要保留
// 两个快照。
//
// 它改变的：切割线之前的历史，从此只存在于切割线所在的快照里，再也不能
// 从 delta 重建。
//
// Collect 在调用方的 goroutine 里运行，一次处理一个对象。各个 catalog
// 互相独立：要同时回收几个，就用你自己的 goroutine。对每个 catalog，
// 同一时间只从一个地方运行它。
func (c *Client) Collect(ctx context.Context, catalog string, k Keep) (res Collected, err error) {
	if err := utils.ValidateCatalog(catalog); err != nil {
		return res, err
	}
	keep, window := k.rule()
	var (
		cut          bool // 有切割线可切
		firstFailure error
	)
	defer func() {
		if cut {
			c.emitEvent(catalog, "Collect", map[string]any{"deltas": res.Deltas, "snaps": res.Snaps, "failed": res.Failed})
		}
	}()
	// sweep 逐页处理一类对象：它删除每个对象，然后把对象已经不在的条目
	// 从索引里移除。
	sweep := func(kind storage.Kind, next deadPager, trim func(context.Context, string, []string) (int64, error), removed *int) error {
		return eachDeadPage(ctx, catalog, keep, window, next, func(page index.Dead) error {
			cut = cut || page.Line != (TimeSeqID{})
			gone := make([]string, 0, len(page.Entries))
			for _, e := range page.Entries {
				if ctx.Err() != nil {
					break // 被要求停止：剩下的不再尝试，所以也不计为失败
				}
				if err := c.deleteObject(ctx, kind, e.URI); err != nil {
					if ctx.Err() != nil {
						break // 这次删除是被叫停打断的，不是没删成：同样不计为失败
					}
					if res.Failed++; firstFailure == nil {
						firstFailure = fmt.Errorf("%s: %w", e.URI, err)
					}
					continue
				}
				gone = append(gone, e.URI)
			}
			// 已知并接受：ctx 已经结束时，这次修剪随之失败，刚删除的
			// 对象仍留在索引里。它不在自己单独的 context 下运行：被要求
			// 停止，Collect 就停止。没有谁读这些条目——它们在切割线
			// 之下——而对下一次运行来说，它们的对象已经不在了，这算
			// 一次成功的删除，所以它会修剪掉这些条目。
			n, err := trim(ctx, catalog, gone)
			*removed += int(n)
			if err != nil {
				return fmt.Errorf("lake: collect %s: trim the index: %w", catalog, err)
			}
			return nil
		})
	}
	if err := sweep(storage.Snap, c.idx.DeadSnaps, c.idx.TrimSnaps, &res.Snaps); err != nil || !cut {
		return res, err // 失败了，或者没有可供切割的快照
	}
	if err := sweep(storage.Delta, c.idx.DeadDeltas, c.idx.TrimDeltas, &res.Deltas); err != nil {
		return res, err
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}
	if firstFailure != nil {
		return res, fmt.Errorf("lake: collect %s: %d objects could not be deleted and stay indexed; the first: %w", catalog, res.Failed, firstFailure)
	}
	return res, nil
}

// deleteObject 通过 Resolver 删除 uri 处的对象。后端说对象不在，就算
// 成功。
func (c *Client) deleteObject(ctx context.Context, kind storage.Kind, uri string) error {
	st, path, err := c.locate(kind, uri)
	if err != nil {
		return err
	}
	d, ok := st.(storage.Deleter)
	if !ok {
		return storage.ErrDeleteNotSupported
	}
	return d.Delete(ctx, path)
}
