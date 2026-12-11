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

// Providers returns a Resolver that takes the providers every process of a
// Lake shares from one place: the Redis hash "lake3:providers". A field is a
// provider's name, as it stands in front of a URI ("oss" in
// oss://bucket/path); its value is the settings to open it with, a JSON
// object whose "type" names one of types:
//
//	oss      {"type":"oss","endpoint":"oss-cn-hangzhou","accessKey":"…","secretKey":"…"}
//	archive  {"type":"oss","endpoint":"oss-cn-shanghai","accessKey":"…","secretKey":"…"}
//
// The returned Resolver works in two stages, by name:
//
//  1. A provider named in the hash is opened from its settings. custom is
//     not asked, so what a name means is said in one place and no process
//     can point it elsewhere.
//  2. Any other name goes to custom: what belongs to one machine and has no
//     place in settings all share — a local directory, an in-memory store, a
//     backend of the program's own. With a nil custom such a name is an
//     error.
//
// A provider that is in the hash and cannot be opened is an error and never
// falls through to custom: bad settings must not send a write somewhere
// else. Settings that are not JSON, name no type, or that their type cannot
// open fail Providers itself. Settings of a type this program was not given
// are left alone — another program's — until that provider is asked for.
//
// The hash is read once, here. A program started before the settings
// changed keeps what it read.
//
// Whoever can read this Redis can read the settings, credentials included:
// it is trusted with the index, and with them.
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
		err    error // for a provider of a type this program was not given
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
