package lake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/hkloudou/lake/v3/internal/utils"
)

// SampleKey 是向 Sampler 查询时用的键：一个字符串，或一个定长的字符串
// 元组（比如一个租户加一个公司代码）。长度是类型的一部分，所以为
// [2]string 声明的 Sampler 不能用三个字符串来调用，而且它是一个普通的值，
// Batch 可以用它作结果的键。
//
// 元组的每个元素是名字的一段：不能为空，也不能包含 "/"。普通的字符串键
// 可以是一个完整的 catalog 名，包括其中的 "/"。
type SampleKey interface {
	string | [2]string | [3]string | [4]string
}

// Sampler 为类型 K 的键派生出一个类型 T 的值，并把它缓存起来。
//
// 一个 Sampler 是三样东西：一个 indicator（它的名字），一个 names 函数，
// 说明一个键读取哪些 catalog，以及一个 loader，从这些 catalog 算出值。
// Lake 只列出 names 函数返回的那些 catalog，并且只在它们都没有变化时才
// 返回缓存的值——自计算以来没有写入，没有 RemoveDelta，没有
// DeleteCatalog。这就是全部的刷新规则：loader 只能依赖它的输入，不能
// 依赖别的任何东西。
//
// 值缓存在 Redis hash "lake3:m:<indicator>" 里，每个键一个字段。它是
// 缓存：如果那个 Redis 连不上，就直接运行 loader；loader 的错误——或
// panic，作为错误报告——会被返回，绝不缓存。Lake 没有让缓存失效的
// 调用——loader 的逻辑变了，就删掉那个 hash，或者给 Sampler 一个新的
// indicator。
type Sampler[K SampleKey, T any] struct {
	indicator string
	names     func(K) []string
	loader    func(context.Context, K, []*ListResult) (T, error)
}

// SampleResult 是 Batch 输出里的一项。
type SampleResult[T any] struct {
	Value T
	Err   error
}

// NewSampler 构建一个可重复使用的 Sampler。
//
// indicator 给这项计算命名（命名规则与 catalog 相同——它会嵌进一个 Redis
// 键里）。names 把一个键映射到它读取的 catalog；loader 收到这个键，以及
// 每个 catalog 一个 ListResult，顺序与 names 返回它们的顺序一致。
// indicator 无效或函数为 nil 时 panic。
func NewSampler[K SampleKey, T any](indicator string, names func(key K) []string, loader func(ctx context.Context, key K, in []*ListResult) (T, error)) *Sampler[K, T] {
	if err := utils.ValidateCatalog(indicator); err != nil {
		panic(fmt.Sprintf("lake: NewSampler invalid indicator: %v", err))
	}
	if names == nil || loader == nil {
		panic("lake: NewSampler names and loader must be non-nil")
	}
	return &Sampler[K, T]{indicator: indicator, names: names, loader: loader}
}

// Sample 返回 key 对应的值：用 pipeline 把这个键的 catalog 列出一次，
// 一次 HMGET，只有未命中时才运行 loader。
func (s *Sampler[K, T]) Sample(ctx context.Context, c *Client, key K) (T, error) {
	r := s.Batch(ctx, c, []K{key})[key]
	return r.Value, r.Err
}

// sampleJob 是正在经过 Batch 的一个键。
type sampleJob[K SampleKey, T any] struct {
	key     K
	field   string        // 派生值缓存 hash 的字段：键的 JSON 形式
	names   []string      // 这个键读取的 catalog
	inputs  []*ListResult // 它们的列出结果，顺序相同
	version string        // 每个输入的名字和状态；派生值缓存的有效性标记
	res     *SampleResult[T]
}

// sampleMemo 是派生值缓存里一个字段的值。解码不成它，或者版本不是读取方
// 期望的那个，都算未命中。
type sampleMemo[T any] struct {
	Version string `json:"v"`
	Data    T      `json:"d"`
}

// Batch 为多个键取派生值：它们读取的每个 catalog 在一次 pipeline 往返里
// 列出（被几个键共用的 catalog 只列出一次），然后是一次 HMGET，然后只对
// 未命中的键运行 loader——一次 10 个。错误按键分别给出。
func (s *Sampler[K, T]) Batch(ctx context.Context, c *Client, keys []K) map[K]*SampleResult[T] {
	out := make(map[K]*SampleResult[T], len(keys))
	var (
		jobs     []*sampleJob[K, T]
		catalogs []string
	)
	for _, key := range keys {
		if out[key] != nil {
			continue
		}
		res := &SampleResult[T]{}
		out[key] = res
		if c == nil {
			res.Err = errors.New("lake: Sample requires a Client")
			continue
		}
		c.emitEvent("", "Sample", map[string]any{"indicator": s.indicator, "key": key})
		field, err := sampleField(key)
		if err != nil {
			res.Err = err
			continue
		}
		names := s.names(key)
		if len(names) == 0 {
			res.Err = fmt.Errorf("lake: sampler %q reads no catalog for key %s", s.indicator, field)
			continue
		}
		jobs = append(jobs, &sampleJob[K, T]{key: key, field: field, names: names, res: res})
		catalogs = append(catalogs, names...)
	}
	if len(jobs) == 0 {
		return out
	}

	slices.Sort(catalogs)
	lists := c.BatchList(ctx, slices.Compact(catalogs))
	var (
		ready  []*sampleJob[K, T]
		fields []string
	)
	for _, j := range jobs {
		for _, name := range j.names {
			l := lists[name]
			if l.Err != nil {
				j.res.Err = fmt.Errorf("lake: sample input %q: %w", name, l.Err)
				break
			}
			j.inputs = append(j.inputs, l)
		}
		if j.res.Err != nil {
			continue
		}
		j.version = inputsVersion(j.inputs)
		ready = append(ready, j)
		fields = append(fields, j.field)
	}
	if len(ready) == 0 {
		return out
	}

	vals, err := c.sampleRdb.HMGet(ctx, c.idx.SampleKey(s.indicator), fields...).Result()
	if err != nil || len(vals) != len(ready) {
		vals = make([]any, len(ready)) // 缓存读不了：全部算未命中
	}
	var (
		wg  sync.WaitGroup
		sem = make(chan struct{}, 10)
	)
	for i, j := range ready {
		raw, _ := vals[i].(string)
		var hit sampleMemo[T]
		// 已知并接受：命中的值在这里解码，在调用方自己的 goroutine 里，所以
		// T 的 JSON 方法里的 panic 会到达调用方，和调用方自己代码里的 panic
		// 一样。Lake 只在它自己启动的 goroutine 里（见下面）把 panic 变成
		// 错误，那里调用方的任何 recover 都够不着。
		if json.Unmarshal([]byte(raw), &hit) == nil && hit.Version == j.version {
			j.res.Value = hit.Data
			continue
		}
		// 只有调用方还想要答案时才等空位：ctx 一结束，就不再启动新的
		// loader，剩下的键得到 ctx 的错误。（已知并接受：已经交给
		// goroutine 的 loader 仍可能在那之后才开始。context 已经给了它，
		// 停下来是它的事。）
		if j.res.Err = ctx.Err(); j.res.Err != nil {
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			j.res.Err = ctx.Err()
			continue
		}
		wg.Go(func() {
			defer func() { <-sem }()
			// 这个 goroutine 是 Batch 自己的，调用方的 recover 够不着：
			// loader、T 的 JSON 方法或事件处理函数里的 panic 会变成这个键
			// 的错误，而不是让进程结束。
			defer func() {
				if r := recover(); r != nil {
					j.res.Err = fmt.Errorf("lake: sampler %q panicked: %v", s.indicator, r)
				}
			}()
			j.res.Value, j.res.Err = s.loadAndCache(ctx, c, j)
		})
	}
	wg.Wait()
	return out
}

// loadAndCache 在并发的调用方之间，对每个 (indicator, key, version) 只
// 运行一次 loader，尽力把结果写回，并交给每个调用方同一个经过 JSON 往返
// 的值。条目带着计算它时所依据的版本，所以根据某次写入或移除之前的列出
// 结果算出的条目，之后就不会再被返回——写回不需要任何屏障。
func (s *Sampler[K, T]) loadAndCache(ctx context.Context, c *Client, j *sampleJob[K, T]) (T, error) {
	raw, err := c.sampleFlight.Do(ctx, s.indicator+"\x00"+j.field+"\x00"+j.version, func() (string, error) {
		// 一次列出的结果可以同时供给几个键的 loader，而 Read* 会把它获取
		// 的 body 存到传给它的 ListResult 上——所以每次运行都读它自己的
		// 副本。（已知并接受：这样一来，对它们共用的 catalog，每次运行都
		// 要自己去获取一遍 delta。这种情况持续到第一次读取保存了快照为止，
		// 而且在那之后派生值也已缓存；共享这些获取，权衡之后没有做。）
		in := make([]*ListResult, len(j.inputs))
		for i, l := range j.inputs {
			cp := *l
			cp.Entries = slices.Clone(l.Entries)
			in[i] = &cp
		}
		v, err := s.loader(ctx, j.key, in)
		if err != nil {
			return "", err
		}
		data, err := json.Marshal(sampleMemo[T]{Version: j.version, Data: v})
		if err != nil {
			return "", fmt.Errorf("marshal sample: %w", err)
		}
		// 已知并接受：写回在领头这次加载的调用方的 context 下运行。如果
		// 那个调用方在 loader 返回之后、这一行之前放弃了，条目就不会写入，
		// 下面的事件会说明这一点，下一次调用会重新计算。无论哪种情况，
		// 写回都只是尽力而为。
		if err := c.sampleRdb.HSet(ctx, c.idx.SampleKey(s.indicator), j.field, data).Err(); err != nil {
			c.emitEvent("", "SampleCacheError", map[string]any{"indicator": s.indicator, "key": j.key, "op": "hset", "err": err.Error()})
		}
		return string(data), nil
	})
	var memo sampleMemo[T]
	if err == nil {
		err = json.Unmarshal([]byte(raw), &memo)
	}
	return memo.Data, err
}

// sampleField 检查一个键，并把它转成派生值缓存 hash 的字段：字符串的
// JSON，或元组的 JSON，所以字符串键和元组永远不会共用一个字段。空元素
// 会被拒绝：数组字面量写短了也能编译，缺的位置上是 ""，而这不能悄悄地
// 读到别的 catalog 上去。元组元素里的 "/" 也会被拒绝：拼成 catalog 名
// 之后，["a/b","c"] 和 ["a","b","c"] 会是两个键下的同一个东西。
func sampleField[K SampleKey](key K) (string, error) {
	var parts []string
	tuple := true
	switch k := any(key).(type) {
	case string:
		parts, tuple = []string{k}, false
	case [2]string:
		parts = k[:]
	case [3]string:
		parts = k[:]
	case [4]string:
		parts = k[:]
	}
	for _, p := range parts {
		if p == "" || !utf8.ValidString(p) {
			return "", fmt.Errorf("lake: sample key %q has an empty or non-UTF-8 element", parts)
		}
		if tuple && strings.Contains(p, "/") {
			return "", fmt.Errorf(`lake: sample key %q: an element of a tuple key is one name segment, without "/"`, parts)
		}
	}
	b, err := json.Marshal(key)
	return string(b), err
}

// inputsVersion 写出每个输入的名字和它被列出时的状态。只有这个字符串
// 没变，派生值缓存的条目才会被返回，所以对任何输入的一次写入都会引起
// 重新计算，names 函数开始读别的东西时也一样。
func inputsVersion(in []*ListResult) string {
	parts := make([]string, len(in))
	for i, l := range in {
		parts[i] = l.catalog + "@" + l.last().String()
	}
	return strings.Join(parts, ",")
}
