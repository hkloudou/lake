package cached

import (
	"bytes"
	"context"
	"fmt"

	"github.com/hkloudou/lake/v3/storage"
)

// cachedStorage 用读穿的 Get 和写穿的 Put 装饰一个 storage.Storage。namespace
// 在共享的缓存里隔离这个后端的键。
type cachedStorage struct {
	namespace string
	base      storage.Storage
	cache     Cache
}

// Get 是读穿的：缓存命中时跳过后端；未命中时从后端加载并存下结果。
//
// 空的回答在这里就已经是错误，所以不会被存下。没有哪个快照是空的，而 Lake
// 拒绝空快照；如果把它留在缓存里，后端重新给出正确回答之后它还会继续被拒绝：
// 在目录里是永远，在 Redis 里则只要它还在被读取就一直如此。
//
// 已知并接受：缓存里已经存着的空条目，即在这里开始拒绝之前收进来的，
// 仍然是缓存给出的回答，Lake 也继续拒绝它。这样的缓存应当清空；这里不查看
// 命中的内容。
func (s cachedStorage) Get(ctx context.Context, path string) ([]byte, error) {
	return s.cache.Take(ctx, s.namespace, path, func() ([]byte, error) {
		data, err := s.base.Get(ctx, path)
		if err == nil && len(bytes.TrimSpace(data)) == 0 {
			return nil, fmt.Errorf("cached: %s/%s is empty", s.namespace, path)
		}
		return data, err
	})
}

// Put 先写入后端，再用同样的字节预热缓存（写穿）。正因如此，刚保存的快照的
// 下一个读取方才能命中缓存，而不必付出一次冷的后端往返。预热是尽力而为的：
// 缓存写入失败绝不会让 Put 失败。
func (s cachedStorage) Put(ctx context.Context, path string, data []byte) error {
	if err := s.base.Put(ctx, path, data); err != nil {
		return err
	}
	_ = s.cache.Set(ctx, s.namespace, path, data)
	return nil
}

// Delete 在后端具备这个能力时直接交给后端，不具备时如实说明。被删除的对象不会
// 从缓存里取出：Lake 只删除再没有任何东西指向的对象，所以不会有谁来要它，缓存
// 会按自己的节奏丢掉它。
func (s cachedStorage) Delete(ctx context.Context, path string) error {
	d, ok := s.base.(storage.Deleter)
	if !ok {
		return storage.ErrDeleteNotSupported
	}
	return d.Delete(ctx, path)
}

// Wrap 在给定的 namespace 下，用读穿（Get）和写穿（Put）的缓存装饰 base。它
// 用于存放快照的后端：这个包装器是一个普通的 Storage，所以它既不做预签名，
// 也不返回元数据，不能存放 delta。
func Wrap(namespace string, base storage.Storage, cache Cache) storage.Storage {
	return cachedStorage{namespace: namespace, base: base, cache: cache}
}

// Resolver 把 policy(provider, bucket) 选出的缓存放在 inner 返回的每个后端的
// 快照前面；policy 的结果为 nil 时，该后端不加缓存。
//
// delta 从不缓存：对于 delta，inner 的 Storage 原样返回。一个 delta 只被读取
// 到下一个快照吸收它为止，之后不再读取；而且它是连同其上传签名时所用的元数据
// 一起读取的，一个只存字节的缓存并不保留这些元数据。
//
// 键以 "provider/bucket" 作为命名空间，而不是以部署作为命名空间：如果两个
// Lake 部署共用一个缓存，而它们的 resolver 把同一对 (provider, bucket) 映射到
// 不同的物理 bucket（例如 staging 和 prod 都把它叫作 "oss"/"data"，却对应各自
// 独立的账号），它们就会在缓存键上冲突，并可能把对方的字节提供出去。给这样的
// 部署分配各自独立的缓存实例/DB，或者使用不同的 provider/bucket 命名。
//
//	snapCache := file.NewCache("/var/cache/lake", 5*time.Minute)
//	resolve := cached.Resolver(backends, func(provider, bucket string) cached.Cache {
//	    return snapCache
//	})
func Resolver(inner storage.Resolver, policy func(provider, bucket string) Cache) storage.Resolver {
	if policy == nil {
		return inner
	}
	return func(kind storage.Kind, provider, bucket string) (storage.Storage, error) {
		base, err := inner(kind, provider, bucket)
		if err != nil || base == nil || kind != storage.Snap {
			return base, err // nil 的 storage 留给 Lake 去拒绝，而不是包装成一个看起来像回事的 storage
		}
		c := policy(provider, bucket)
		if c == nil {
			return base, nil
		}
		return Wrap(provider+"/"+bucket, base, c), nil
	}
}
