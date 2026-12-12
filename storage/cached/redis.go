package cached

import (
	"context"
	"time"

	"github.com/hkloudou/lake/v3/internal/xsync"
	"github.com/redis/go-redis/v9"
)

// RedisCache is a Redis-backed Cache: one TTL'd string per object, so an
// allkeys-lru cache tier evicts per key. It holds only rebuildable bytes.
type RedisCache struct {
	client *redis.Client
	ttl    time.Duration
	flight xsync.SingleFlight[[]byte]
}

// NewRedisCache returns a cache in the given Redis. It panics on a nil
// client, as lake.New does: that is a mistake of the program, to be seen
// where it is made and not at the first read.
func NewRedisCache(client *redis.Client, ttl time.Duration) *RedisCache {
	if client == nil {
		panic("cached: NewRedisCache requires a *redis.Client")
	}
	return &RedisCache{client: client, ttl: ttl}
}

// cacheKey is "lake3:c:{namespace}:{path}". Like every Redis key of Lake's
// it starts with "lake3", whichever Redis the cache is in.
func (c *RedisCache) cacheKey(namespace, key string) string {
	return "lake3:c:" + namespace + ":" + key
}

// Take is read-through. A hit is served directly (GetEx also slides the
// TTL); a miss — or a cache-Redis error — runs the loader once per key across
// concurrent callers and stores the result best-effort. Every caller gets a
// private slice: Lake lets callers mutate the documents built from it.
func (c *RedisCache) Take(ctx context.Context, namespace, key string, loader func() ([]byte, error)) ([]byte, error) {
	cacheKey := c.cacheKey(namespace, key)
	if data, err := c.client.GetEx(ctx, cacheKey, c.ttl).Bytes(); err == nil {
		return data, nil
	}
	data, err := c.flight.Do(ctx, cacheKey, func() ([]byte, error) {
		data, err := loader()
		if err == nil {
			_ = c.client.Set(ctx, cacheKey, data, c.ttl).Err() // best-effort
		}
		return data, err
	})
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), data...), nil
}

// Set writes data through to the cache (write-through warming).
func (c *RedisCache) Set(ctx context.Context, namespace, key string, data []byte) error {
	return c.client.Set(ctx, c.cacheKey(namespace, key), data, c.ttl).Err()
}
