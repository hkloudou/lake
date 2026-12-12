package lake

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/hkloudou/lake/v3/internal/index"
	"github.com/hkloudou/lake/v3/internal/utils"
	"github.com/hkloudou/lake/v3/internal/xsync"
	"github.com/hkloudou/lake/v3/storage"
	"github.com/redis/go-redis/v9"
)

// Client 是 Lake v3 的入口。所有东西都在 New 的时候显式接好：权威的索引
// Redis 和一个存储 Resolver。Lake 核心从不导入云 SDK；它只调用 Resolver
// 返回的 Storage。Client 没有后台 goroutine，也没有需要关闭的东西。
type Client struct {
	idx       *index.Index  // 索引，在持久的 Redis 里
	sampleRdb *redis.Client // 派生值缓存 hash；默认用索引 Redis
	resolve   storage.Resolver

	snapProvider  string // WithSnapTarget；"" 表示关闭自动快照
	snapBucket    string
	snapMinDeltas int

	storMu sync.Mutex
	stores map[string]storage.Storage // 按 (kind, provider, bucket) 缓存

	snapSaving   sync.Map                   // 每个 catalog 一道闸：同一时间只有一次异步快照保存
	sampleFlight xsync.SingleFlight[string] // 给并发的派生值 loader 去重

	handlers atomic.Pointer[[]EventHandler]
	useMu    sync.Mutex
}

type option struct {
	sampleRdb     *redis.Client
	snapProvider  string
	snapBucket    string
	snapMinDeltas int
}

// keyPrefix 是 Lake 写入的每个 Redis 键的开头。它是固定的，所以一个
// Redis DB 里放一个 Lake：不同的部署（比如测试和生产）用不同的
// Redis DB——索引和派生值缓存都是如此。
const keyPrefix = "lake3"

// New 创建一个 Lake 客户端。rdb 是持久的索引 Redis；resolve 把
// (kind, provider, bucket) 映射到一个 Storage。参数为 nil 时 panic
// （程序员的错误）。
func New(rdb *redis.Client, resolve storage.Resolver, opts ...func(*option)) *Client {
	return newClient(keyPrefix, rdb, resolve, opts...)
}

// newClient 是把键前缀作为参数的 New。只有测试会传自己的前缀：这让测试
// 可以共用开发者的 Redis，既不碰它里面别的键，也不用清空它。
func newClient(prefix string, rdb *redis.Client, resolve storage.Resolver, opts ...func(*option)) *Client {
	if rdb == nil || resolve == nil {
		panic("lake: New requires an index *redis.Client and a storage.Resolver")
	}
	o := &option{sampleRdb: rdb, snapMinDeltas: 1}
	for _, fn := range opts {
		fn(o)
	}
	return &Client{
		idx:           index.New(rdb, prefix),
		sampleRdb:     o.sampleRdb,
		resolve:       resolve,
		snapProvider:  o.snapProvider,
		snapBucket:    o.snapBucket,
		snapMinDeltas: o.snapMinDeltas,
		stores:        map[string]storage.Storage{},
	}
}

// WithSnapTarget 设置读取把它们生成的快照保存到哪里。不传它，或者两个都
// 传空，就关闭快照（读取会重放全部 delta）。provider/bucket 无效时
// panic：两者都会嵌进每个快照的 URI，一个为空一个有值只可能是配置错误。
func WithSnapTarget(provider, bucket string) func(*option) {
	if provider == "" && bucket == "" {
		return func(*option) {}
	}
	if err := utils.ValidateStorageProvider(provider); err != nil {
		panic(fmt.Errorf("lake: WithSnapTarget: %w", err))
	}
	if err := utils.ValidateStorageBucket(bucket); err != nil {
		panic(fmt.Errorf("lake: WithSnapTarget: %w", err))
	}
	return func(o *option) { o.snapProvider, o.snapBucket = provider, bucket }
}

// WithSnapMinDeltas 设置当前快照之后要累积多少个 delta，读取才保存一个
// 新快照（默认 1）。一次快照要上传整个文档，所以在又大又热的 catalog 上，
// 调高 n 是用每次读取最多重放 n-1 个 delta，换掉这种写放大。n < 1 时
// panic。
func WithSnapMinDeltas(n int) func(*option) {
	if n < 1 {
		panic(fmt.Sprintf("lake: WithSnapMinDeltas requires n >= 1, got %d", n))
	}
	return func(o *option) { o.snapMinDeltas = n }
}

// WithSampleCacheRedis 把派生值缓存 hash（"lake3:m:*"）放到一个单独的、
// 可淘汰的 Redis 上。默认用索引 Redis。传 nil 时 panic。
func WithSampleCacheRedis(rdb *redis.Client) func(*option) {
	if rdb == nil {
		panic("lake: WithSampleCacheRedis requires a *redis.Client")
	}
	return func(o *option) { o.sampleRdb = rdb }
}

// storageFor 解析并缓存 (kind, provider, bucket) 对应的 Storage；对每个
// 不同的三元组，Resolver 最多运行一次。
func (c *Client) storageFor(kind storage.Kind, provider, bucket string) (storage.Storage, error) {
	if provider == "" || bucket == "" {
		return nil, fmt.Errorf("lake: empty provider/bucket (%q/%q)", provider, bucket)
	}
	// 已知并接受：每获取一个对象，就要格式化一次键、加一次锁。与随后发给
	// 对象存储的那个请求相比，这两样都小到测不出来。
	key := fmt.Sprintf("%d|%s|%s", kind, provider, bucket)
	c.storMu.Lock()
	defer c.storMu.Unlock()
	if s := c.stores[key]; s != nil {
		return s, nil
	}
	s, err := c.resolve(kind, provider, bucket)
	if err != nil {
		return nil, fmt.Errorf("lake: resolve %s %s://%s: %w", kind, provider, bucket, err)
	}
	if s == nil {
		return nil, fmt.Errorf("lake: resolver returned nil storage for %s %s://%s", kind, provider, bucket)
	}
	c.stores[key] = s
	return s, nil
}
