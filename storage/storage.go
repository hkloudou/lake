// Package storage 定义 Lake 的对象存储契约。Lake 本身与具体存储无关——它从不
// 导入任何云 SDK。嵌入 Lake 的程序提供一个 Resolver，把一组 (kind, provider,
// bucket) 映射到一个限定在单个 bucket 上的 Storage；现成的后端放在可选的
// 子包里（storage/oss、storage/file、storage/mem）。
package storage

import (
	"context"
	"errors"
	"strconv"
	"time"
)

// Storage 是限定在单个 bucket 上的对象存储。Resolver 已经把它绑定到一组
// (provider, bucket)，所以各方法只接收 path：bucket 内的对象键。它完整地定位
// 对象，也正是 Lake 以 URI（provider://bucket/path）的形式记在索引里的内容，
// 所以这个 URI 是一个可移植的定位符。每个 path 都是所属 catalog 的名称、"/"
// 和一个文件名——当写入要求了分片前缀时，前面还有一个由四位十六进制数字和
// "~/" 组成的分片前缀。
//
// 后端要存放快照，只需要 Get 和 Put。存放 delta 的后端同时还是 Presigner 和
// MetaGetter。
type Storage interface {
	Get(ctx context.Context, path string) ([]byte, error)
	Put(ctx context.Context, path string, data []byte) error
}

// Presigner 是存放 delta 的写入那一半：一个能为客户端直接上传签出 HTTP 签名
// URL 的 Storage，PresignOptions.UserMetadata 会被签进这个 URL，这样对象就
// 恰好带着这些元数据保存。OSS 后端实现了它；对于没有实现它的后端，
// NewWriteHandle 返回 ErrPresignNotSupported。
type Presigner interface {
	PresignPut(ctx context.Context, path string, opts PresignOptions) (PresignedUpload, error)
}

// MetaGetter 是存放 delta 的读取那一半：也就是 Get，外加对象上传时带的用户
// 元数据。delta 的字段路径和合并类型只保存在那里，别处没有，所以一次读取需要
// 在同一个请求里把它们连同 body 一起取回。
type MetaGetter interface {
	// GetWithMeta 返回对象及其用户元数据，键是当初交给 PresignPut 时用的键
	// （"path"，而不是 "x-oss-meta-path"），全部小写。
	GetWithMeta(ctx context.Context, path string) (data []byte, meta map[string]string, err error)
}

// Deleter 是一项可选能力：一个能删除对象的 Storage。Lake 只在
// Client.Collect 里做删除。
//
// 删除一个不存在的对象不算错误：当存储说对象不存在时，Delete 返回 nil。其他
// 任何情况——没有权限、没有这个 bucket、请求失败——都是错误，这时 Lake 会
// 保留指向该对象的索引条目。
type Deleter interface {
	Delete(ctx context.Context, path string) error
}

// Kind 告诉 Resolver，Lake 即将访问的是哪一类对象，这样它就能按类别路由——
// 选择存储层级、给指标打标签——而不必检查路径，也不必依赖 bucket 的命名。
// 对象存储里永远只有这两类。
type Kind uint8

const (
	Delta Kind = iota // 一次写入的 body：由客户端上传，只在被某个快照吸收之前才会被读取
	Snap              // 打包好的检查点：每次读取该 catalog 时都会读它
)

// String 必须保持穷尽：将来新增的 Kind 不能在日志、错误信息或指标里被错标成
// 某个已有的 Kind。
func (k Kind) String() string {
	switch k {
	case Delta:
		return "delta"
	case Snap:
		return "snap"
	default:
		return "kind(" + strconv.Itoa(int(k)) + ")"
	}
}

// Resolver 把一组 (kind, provider, bucket) 映射到一个限定在单个 bucket 上的
// Storage。它是 Lake 客户端唯一的存储注入点（传给 lake.New）：有了 kind，
// 即使快照和 delta 共用一个 bucket，它也能把两者路由到不同的地方。凭证、
// endpoint、连接池、多账号路由全部由实现负责；Lake 只会调用返回的 Storage。
// 在读取路径上，Client 会按 (kind, provider, bucket) 记住结果，但
// NewWriteHandle 每签出一个 handle 都会调用一次 Resolver，而且可能是并发
// 调用——所以 Resolver 必须开销小，并且可以安全地并发使用：在闭包外面只构建
// 一次 SDK 客户端，在闭包里面只做查找（oss / mem 后端和 cached.Resolver 都是
// 这样做的）。
type Resolver func(kind Kind, provider, bucket string) (Storage, error)

// ProviderType 是一种可以根据保存在 Redis 里的设置打开的存储（见
// lake.Providers）。能以这种方式打开的后端包会导出一个 ProviderType，它们
// 当中没有哪个是特殊的：程序支持哪些类型，就把哪些交给 lake.Providers，由它
// 按 Name 来挑选。
type ProviderType struct {
	// Name 是 provider 的设置里写的 "type"，例如 "oss"。
	Name string
	// Open 根据 provider 的设置构建它——设置就是为它保存的那段 JSON，其中也包含
	// "type"——并返回用来给出其 bucket 的函数。它只被调用一次，就在读到设置的
	// 时候。
	Open func(settings []byte) (func(bucket string) Storage, error)
}

// PresignOptions 用来调整被签名的 PUT。
type PresignOptions struct {
	TTL          time.Duration     // 签名有效期
	UserMetadata map[string]string // 会被签名，并作为对象元数据保存（在 OSS 上是 x-oss-meta-*）；键由小写字母、数字和 "-" 组成
	ContentType  string            // 可选；如果设置了，会被签名，而且是必需的
}

// PresignedUpload 是交还给客户端的、可序列化为 JSON 的结果。
type PresignedUpload struct {
	URL     string            `json:"url"`
	Method  string            `json:"method"`
	Headers map[string]string `json:"headers"`
}

// ErrDeleteNotSupported 在 Client.Collect 要删除一个对象、而对象所在的后端
// 不是 Deleter 时返回。
var ErrDeleteNotSupported = errors.New("storage: this backend cannot delete objects")

// ErrMetaNotSupported 在从一个不是 MetaGetter 的后端读取 delta 时返回。
var ErrMetaNotSupported = errors.New("storage: this backend cannot return object metadata, so it cannot hold deltas")

// ErrPresignNotSupported 由不具备预签名能力的后端返回。
var ErrPresignNotSupported = errors.New("storage: presigned uploads not supported by this backend")
