// Package cached 是一个现成的缓存装饰器，适用于任何 storage.Storage，
// 在 storage.Resolver 里（与各存储后端一起）组合。Lake 核心不关心缓存：它
// 只会对 Resolver 返回的 Storage 调用 Get/Put，所以缓存完全是嵌入方的事，
// 在这里接入。
//
// Wrap 给 Get 加上读穿缓存，给 Put 加上写穿预热；正是后者使得刚保存的快照
// 在下一次读取时由缓存提供，而不必经过一次冷的对象存储往返。它用于快照：
// 这个包装器既不做预签名，也不返回对象的元数据，Resolver 也从不把它放在
// delta 的后端前面。
package cached

import "context"

// Cache 是一个以 (namespace, key) 为键的 []byte 缓存。Take 是读穿的，未命中时
// 以 single flight 的方式运行 loader；Set 是写穿路径，用调用方手里已有的字节
// 预热缓存。自带两种：这里的 NewRedisCache，以及用于目录里的快照缓存的
// file.NewCache（storage/file）。
type Cache interface {
	Take(ctx context.Context, namespace, key string, loader func() ([]byte, error)) ([]byte, error)
	Set(ctx context.Context, namespace, key string, data []byte) error
}
