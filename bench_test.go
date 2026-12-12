package lake

import (
	"context"
	"fmt"
	"testing"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/merge"
)

// 基准测试连接的是和集成测试相同的本地 Redis（127.0.0.1:6379，通过共用的
// testing.TB 辅助函数），Redis 不可达时跳过。每次运行使用唯一的前缀，只删除
// 自己的键。

// benchClient 把一个 Client 接到本地 Redis + 内存存储上，并用 nDeltas 次
// 替换根路径的写入给 catalog 预置数据。
func benchClient(b *testing.B, nDeltas int) (*Client, context.Context) {
	c, store, ctx := newMemClient(b)
	for i := 0; i < nDeltas; i++ {
		writeDelta(b, c, store, "bench", "/", MergeTypeReplace, fmt.Sprintf(`{"n":%d,"payload":"0123456789abcdef"}`, i))
	}
	return c, ctx
}

// BenchmarkList 测量原子列出脚本的一次往返：一个没有快照、有 3 个 delta 的
// catalog——日常读取索引的开销。
func BenchmarkList(b *testing.B) {
	c, ctx := benchClient(b, 3)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if lr := c.List(ctx, "bench"); lr.Err != nil {
			b.Fatal(lr.Err)
		}
	}
}

// BenchmarkBatchList100 测量在一个 pipeline 里列出 100 个 catalog（其中
// 99 个是空的——这是机群仪表盘一次轮询的形态）。
func BenchmarkBatchList100(b *testing.B) {
	c, ctx := benchClient(b, 3)
	catalogs := make([]string, 100)
	for i := range catalogs {
		catalogs[i] = fmt.Sprintf("bench/other-%d", i)
	}
	catalogs[0] = "bench"
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out := c.BatchList(ctx, catalogs)
		if r := out["bench"]; r == nil || r.Err != nil {
			b.Fatalf("BatchList: %v", r)
		}
	}
}

// BenchmarkNotify 测量写入提交脚本（分配 seqid + ZADD）。
func BenchmarkNotify(b *testing.B) {
	c, ctx := benchClient(b, 0)
	h, err := beginWrite(c, WriteRequest{
		Catalog: "bench", Path: "/", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data",
	})
	if err != nil {
		b.Fatalf("NewWriteHandle: %v", err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.idx.Notify(ctx, "bench", fmt.Sprintf("%s.%d", h.URI, i)); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkRead 测量完整的读取路径（列出 → 从 mem 存储并行获取 body →
// 合并），对象是一个有 10 个 delta 的 catalog，不生成快照。
func BenchmarkRead(b *testing.B) {
	c, ctx := benchClient(b, 10)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lr := c.List(ctx, "bench")
		if lr.Err != nil {
			b.Fatal(lr.Err)
		}
		if _, err := ReadBytes(ctx, lr); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkSampleHit 测量派生值已缓存时的快速路径：一次走 pipeline 的列出
// 和一次 HMGET，缓存命中，loader 不运行。
func BenchmarkSampleHit(b *testing.B) {
	c, ctx := benchClient(b, 3)
	sampler := NewSampler("bench-ind", oneCatalog, func(_ context.Context, _ string, in []*ListResult) (int, error) {
		return len(in[0].Entries), nil
	})
	if _, err := sampler.Sample(ctx, c, "bench"); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := sampler.Sample(ctx, c, "bench"); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkMerge50 测量纯合并的 CPU 开销：在一个不大的文档上合并一条 50 个
// delta 的 RFC7396 链——不涉及 Redis，不涉及存储。
func BenchmarkMerge50(b *testing.B) {
	base := []byte(`{"a":{"b":1,"c":[1,2,3]},"d":"x"}`)
	entries := make([]index.DeltaInfo, 0, 50)
	for i := 0; i < 50; i++ {
		entries = append(entries, index.DeltaInfo{
			MergeType: index.MergeTypeRFC7396,
			Path:      "/",
			Body:      []byte(fmt.Sprintf(`{"k%d":%d}`, i%7, i)),
		})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := merge.Merge(base, entries); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkMerge50Scoped 测量在一个更大的文档上的一条 50 个 delta 的链，
// 其中都是限定到字段的写入，每次写入只拼接一个大缓冲区里的一个字段。
func BenchmarkMerge50Scoped(b *testing.B) {
	var doc []byte
	doc = append(doc, '{')
	for i := 0; i < 200; i++ {
		if i > 0 {
			doc = append(doc, ',')
		}
		doc = append(doc, fmt.Sprintf(`"f%d":{"v":%d,"s":"0123456789abcdef"}`, i, i)...)
	}
	doc = append(doc, '}')

	entries := make([]index.DeltaInfo, 0, 50)
	for i := 0; i < 50; i++ {
		entries = append(entries, index.DeltaInfo{
			MergeType: index.MergeTypeReplace,
			Path:      fmt.Sprintf("/f%d/v", i*3),
			Body:      []byte(fmt.Sprintf("%d", i+1000)),
		})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := merge.Merge(doc, entries); err != nil {
			b.Fatal(err)
		}
	}
}
