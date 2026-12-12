package lake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/hkloudou/lake/v3/internal/utils"
	"github.com/hkloudou/lake/v3/storage"
	"github.com/redis/go-redis/v9"
)

// Providers 返回一个 Resolver，它从同一个地方取得一个 Lake 的所有进程
// 共用的 provider：Redis hash "lake3:providers"。字段是 provider 的名字，
// 也就是写在 URI 最前面的那个（oss://bucket/path 里的 "oss"）；值是打开
// 它所用的设置，一个 JSON 对象，其中的 "type" 指明 types 里的一个：
//
//	oss      {"type":"oss","region":"cn-hangzhou","accessKey":"…","secretKey":"…"}
//	archive  {"type":"oss","region":"cn-shanghai","accessKey":"…","secretKey":"…"}
//
// 返回的 Resolver 按名字分两步工作：
//
//  1. hash 里有名字的 provider，按它的设置打开。不会去问 custom，所以一个
//     名字是什么意思只在一个地方说明，任何进程都不能把它指到别处。
//  2. 其他名字都交给 custom：那些属于某一台机器、不该放进大家共用的设置
//     里的东西——本地目录、内存存储、程序自己的后端。custom 为 nil 时，
//     这样的名字是一个错误。
//
// 在 hash 里却打不开的 provider 是一个错误，绝不会落到 custom 上：坏的
// 设置不能把一次写入送到别的地方去。设置不是 JSON、没有指明 type、或者
// 它的 type 打不开它，都会让 Providers 本身失败。如果设置的 type 没有
// 交给这个程序，就不去动它——那是别的程序的——直到有人要用那个
// provider 为止。
//
// hash 只读一次，就在这里。在设置变更之前启动的程序，保留它当时读到的
// 内容。
//
// 谁能读这个 Redis，谁就能读到这些设置，包括凭证：它在索引上是可信的，
// 在这些设置上也是。
func Providers(ctx context.Context, rdb *redis.Client, custom storage.Resolver, types ...storage.ProviderType) (storage.Resolver, error) {
	return providers(ctx, rdb, keyPrefix, custom, types...)
}

func providers(ctx context.Context, rdb *redis.Client, prefix string, custom storage.Resolver, types ...storage.ProviderType) (storage.Resolver, error) {
	if rdb == nil {
		return nil, errors.New("lake: Providers requires a *redis.Client")
	}
	byName := make(map[string]storage.ProviderType, len(types))
	for _, t := range types {
		if t.Name == "" || t.Open == nil {
			return nil, errors.New("lake: Providers: a provider type needs a Name and an Open")
		}
		if _, twice := byName[t.Name]; twice {
			return nil, fmt.Errorf("lake: Providers: the type %q was given twice", t.Name)
		}
		byName[t.Name] = t
	}

	key := prefix + ":providers"
	all, err := rdb.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, fmt.Errorf("lake: read %s: %w", key, err)
	}
	type opened struct {
		bucket func(string) storage.Storage
		err    error // 用于 type 没有交给这个程序的 provider
	}
	shared := make(map[string]opened, len(all))
	for name, settings := range all {
		if err := utils.ValidateStorageProvider(name); err != nil {
			return nil, fmt.Errorf("lake: %s: %w", key, err)
		}
		var head struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal([]byte(settings), &head); err != nil || head.Type == "" {
			return nil, fmt.Errorf(`lake: %s: the settings of %q are not a JSON object with a "type"`, key, name)
		}
		t, known := byName[head.Type]
		if !known {
			shared[name] = opened{err: fmt.Errorf("lake: provider %q is of type %q, which this program was not given to Providers", name, head.Type)}
			continue
		}
		bucket, err := t.Open([]byte(settings))
		if err == nil && bucket == nil {
			err = errors.New("the type opened nothing")
		}
		if err != nil {
			return nil, fmt.Errorf("lake: %s: open %q (type %s): %w", key, name, head.Type, err)
		}
		shared[name] = opened{bucket: bucket}
	}

	return func(kind storage.Kind, provider, bucket string) (storage.Storage, error) {
		p, ok := shared[provider]
		if !ok {
			if custom == nil {
				return nil, fmt.Errorf("lake: unknown provider %q: it is not in %s and there is no custom resolver", provider, key)
			}
			return custom(kind, provider, bucket)
		}
		if p.err != nil {
			return nil, p.err
		}
		st := p.bucket(bucket)
		if st == nil {
			return nil, fmt.Errorf("lake: provider %q has no storage for the bucket %q", provider, bucket)
		}
		return st, nil
	}, nil
}
