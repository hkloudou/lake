package index

import "github.com/redis/go-redis/v9"

// Index 是 Lake 的 Redis 索引：每个 catalog 有 delta 日志、快照记录和 tsSeq
// 分配器，全都在同一个键前缀之下（lake 包总是传入 "lake3"；测试传入它们
// 自己的前缀）。
//
//	lake3:d:{catalog}   ZSet    delta 日志；score = ts + seq/1e6（写入的 tsSeq），member = delta 对象的 uri
//	lake3:s:{catalog}   ZSet    快照；score = 截止点的 score，member = 快照的 uri；score 最高的是当前快照
//	lake3:seq:{catalog} String  最后签发的 "ts_seq"（TTL 7 天）
//	lake3:l:{catalog}   String  快照保存锁（TTL 1 分钟）
//	lake3:m:{indicator} Hash    派生值缓存（归 lake 包所有）
type Index struct {
	rdb    *redis.Client
	prefix string
}

func New(rdb *redis.Client, prefix string) *Index { return &Index{rdb: rdb, prefix: prefix} }

func (x *Index) deltaKey(catalog string) string { return x.prefix + ":d:" + catalog }
func (x *Index) snapKey(catalog string) string  { return x.snapKeyPrefix() + catalog }
func (x *Index) snapKeyPrefix() string          { return x.prefix + ":s:" }
func (x *Index) allocKey(catalog string) string { return x.prefix + ":seq:" + catalog }
func (x *Index) lockKey(catalog string) string  { return x.prefix + ":l:" + catalog }

// SampleKey 是一个派生值 indicator 的派生值缓存 hash（每个派生值的键一个
// 字段）。
func (x *Index) SampleKey(indicator string) string { return x.prefix + ":m:" + indicator }
