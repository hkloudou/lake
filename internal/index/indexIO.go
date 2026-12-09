package index

import "github.com/redis/go-redis/v9"

// Index is Lake's Redis index: per catalog the delta log, the snapshot
// records, the removal generation and the tsSeq allocator, and the notify
// dedup records, all under one key prefix (the lake package always passes
// "lake3"; tests pass their own).
//
//	lake3:d:{catalog}   ZSet    delta log; score = ts + seq/1e6, member = [mergeType, path, tsSeq, uri]
//	lake3:s:{catalog}   ZSet    snapshots; score = that of the stop, member = [tsSeq, uri]; the highest is live
//	lake3:rg:{catalog}  String  removal generation (absent = 0)
//	lake3:seq:{catalog} String  last issued "ts_seq" (7-day TTL)
//	lake3:n:{uri}       String  member committed for this write (dedup, 1-hour TTL)
//	lake3:m:{indicator} Hash    sample memo (owned by the lake package)
type Index struct {
	rdb    *redis.Client
	prefix string
}

func New(rdb *redis.Client, prefix string) *Index { return &Index{rdb: rdb, prefix: prefix} }

func (x *Index) Prefix() string { return x.prefix }

func (x *Index) deltaKey(catalog string) string { return x.prefix + ":d:" + catalog }
func (x *Index) snapKey(catalog string) string  { return x.snapKeyPrefix() + catalog }
func (x *Index) snapKeyPrefix() string          { return x.prefix + ":s:" }
func (x *Index) genKey(catalog string) string   { return x.prefix + ":rg:" + catalog }
func (x *Index) allocKey(catalog string) string { return x.prefix + ":seq:" + catalog }
func (x *Index) dedupKey(uri string) string     { return x.prefix + ":n:" + uri }

// SampleKey is the memo hash of one sample indicator (one field per sample key).
func (x *Index) SampleKey(indicator string) string { return x.prefix + ":m:" + indicator }
