package cached

import (
	"context"
	"time"

	"github.com/hkloudou/lake/v3/internal/xsync"
	"github.com/redis/go-redis/v9"
)

// RedisCache 是基于 Redis 的 Cache：每个对象一个带 TTL 的 string，所以
// allkeys-lru 的缓存层按键淘汰。它只存放可以重建的字节。
type RedisCache struct {
	client *redis.Client
	ttl    time.Duration
	flight xsync.SingleFlight[[]byte]
}

// NewRedisCache 返回位于给定 Redis 里的一个缓存。client 为 nil 时它会 panic，
// 和 lake.New 一样：那是程序的错误，应当在犯错的地方就被看到，而不是等到
// 第一次读取。
func NewRedisCache(client *redis.Client, ttl time.Duration) *RedisCache {
	if client == nil {
		panic("cached: NewRedisCache requires a *redis.Client")
	}
	return &RedisCache{client: client, ttl: ttl}
}

// cacheKey 是 "lake3:c:{namespace}:{path}"。和 Lake 的每个 Redis 键一样，它
// 以 "lake3" 开头，不管缓存在哪个 Redis 里。
func (c *RedisCache) cacheKey(namespace, key string) string {
	return "lake3:c:" + namespace + ":" + key
}

// Take 是读穿的。命中时直接返回（GetEx 同时顺延 TTL）；未命中，或者缓存 Redis
// 出错时，loader 在并发的调用方之间对每个键只运行一次，结果尽力而为地存入。
// 每个调用方得到一个私有的切片：Lake 允许调用方修改由它构建出的文档。
func (c *RedisCache) Take(ctx context.Context, namespace, key string, loader func() ([]byte, error)) ([]byte, error) {
	cacheKey := c.cacheKey(namespace, key)
	if data, err := c.client.GetEx(ctx, cacheKey, c.ttl).Bytes(); err == nil {
		return data, nil
	}
	data, err := c.flight.Do(ctx, cacheKey, func() ([]byte, error) {
		data, err := loader()
		if err == nil {
			_ = c.client.Set(ctx, cacheKey, data, c.ttl).Err() // 尽力而为
		}
		return data, err
	})
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), data...), nil
}

// Set 把 data 写穿到缓存（写穿预热）。
func (c *RedisCache) Set(ctx context.Context, namespace, key string, data []byte) error {
	return c.client.Set(ctx, c.cacheKey(namespace, key), data, c.ttl).Err()
}
