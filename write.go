package lake

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/internal/utils"
	"github.com/hkloudou/lake/v3/storage"
)

// ErrPresignNotSupported 由 NewWriteHandle 返回，表示解析出的后端不能签发
// 预签名 URL（内存后端）。
var ErrPresignNotSupported = storage.ErrPresignNotSupported

const defaultUploadTTL = 15 * time.Minute

// delta 对象上传时带的元数据。这次写入落在文档的什么位置、如何合并，
// 只有它这一处记录：索引里有对象的 URI 和它在顺序中的位置，别的什么都
// 没有。
const (
	metaPath      = "path"
	metaMergeType = "merge-type"
)

// WriteRequest 描述一次即将发生的写入。Provider + Bucket 决定 body 落在
// 哪里，每次写入各自指定；索引把它记录为 provider://bucket/path。
type WriteRequest struct {
	Catalog   string    `json:"catalog"`
	Path      string    `json:"path"`      // JSON 路径；"/" 表示根
	MergeType MergeType `json:"mergeType"` // Replace 或 RFC7396
	Provider  string    `json:"provider"`
	Bucket    string    `json:"bucket"`

	// Shard 分散一个 bucket 的负载。设置之后，这次写入的对象存放在一个由它
	// 算出的四位十六进制数字的前缀之下——它的 MD5 的前四位，再加 "~"——
	// 前缀放在 catalog 前面：分片 "c42" 得到 "e853~/acme/c42/orders/….dat"。
	// 对象存储按键的顺序给 bucket 分区，在键的最前面放一段短哈希，是它们
	// 针对高负载给出的建议。catalog 的名字不变，快照存放在它截止的那次写入
	// 的前缀之下，所以读取方什么都不需要知道。一个 catalog 的每次写入都要
	// 给同一个分片，否则它的对象会落到几个前缀之下。空表示不加前缀。
	Shard string `json:"shard,omitempty"`
}

// WriteHandle 是 NewWriteHandle 返回、WriteNotify 接收的东西：catalog，
// 以及 body 要去的那个对象的 URI。Catalog 是 delta 日志的键，URI 是其中
// 的条目；关于这次写入，handle 里再没有别的。它的字段路径和合并类型被
// 签进 Upload，随对象一起保存，再从对象读回，所以携带 handle 的人改不了
// 它们。
//
// Upload 是给调用方做 PUT 用的，WriteNotify 会忽略它，所以客户端 notify
// 时可以把它去掉。handle 可以序列化成 JSON，所以非 Go 的客户端也能完成
// 上传，再把它送回一个 notify 端点。谁可以签发、谁可以 notify，不是
// Lake 关心的事：请在 HTTP 层对这些端点做认证。
//
// 已知并接受：这也包括 URI 里的 provider 和 bucket。WriteNotify 检查 URI
// 是 Catalog 的一个 delta 对象，至于它在哪里则一概不查；handle 里写的是
// 什么 provider 和 bucket，Lake 就解析什么。handle 本来就该原样回来——
// 由签发它的端点签名，比如用 JWT——所以这里没有允许的 bucket 列表，也
// 没有供调用方用来做这种检查的 URI 解析器。
type WriteHandle struct {
	Catalog string `json:"catalog"`
	URI     string `json:"uri"` // provider://bucket/key：这次写入在索引里的条目

	// Upload 是由调用方自己执行的预签名 PUT：用 Method 把 body 发到 URL，
	// 并原样带上 Headers 里的每个请求头。
	Upload storage.PresignedUpload `json:"upload,omitzero"`
}

// WriteOption 调整预签名调用。
type WriteOption func(*writeOpts)

type writeOpts struct {
	ttl         time.Duration
	contentType string
}

// WithUploadTTL 覆盖签名 URL 的有效期（默认 15 min）。
func WithUploadTTL(d time.Duration) WriteOption {
	return func(o *writeOpts) { o.ttl = d }
}

// WithUploadContentType 把 Content-Type 固定进签名 URL。
func WithUploadContentType(ct string) WriteOption {
	return func(o *writeOpts) { o.contentType = ct }
}

// NewWriteHandle 开始一次写入：它预留一个 UUID，推导出对象路径，并针对
// resolve 把 req.Provider / req.Bucket 映射到的那个存储签出一个
// PUT URL——用的是读取所用的同一个 Resolver，所以索引里记录的 URI 和
// 客户端上传到的 URL 永远不会指向不同的地方。它不需要 Client，也不需要
// Redis——纯本地计算加一次预签名调用——所以任何持有对象存储凭证的程序
// （API 服务器、网关、预先签发上传的批处理任务）都可以生成 handle，再
// 交给 WriteNotify。每个 handle 调用一次 resolve，所以它必须开销很小，
// 并且可以安全地并发使用（见 storage.Resolver）。
func NewWriteHandle(ctx context.Context, req WriteRequest, resolve storage.Resolver, opts ...WriteOption) (*WriteHandle, error) {
	if err := validateTarget(req.Catalog, req.Provider, req.Bucket); err != nil {
		return nil, err
	}
	if err := utils.ValidateFieldPath(req.Path); err != nil {
		return nil, err
	}
	if req.MergeType < MergeTypeReplace || req.MergeType > MergeTypeRFC7396 {
		return nil, fmt.Errorf("invalid mergeType: %d", req.MergeType)
	}
	if resolve == nil {
		return nil, errors.New("lake: NewWriteHandle requires a storage.Resolver")
	}
	st, err := resolve(storage.Delta, req.Provider, req.Bucket)
	if err != nil {
		return nil, fmt.Errorf("resolve %s://%s: %w", req.Provider, req.Bucket, err)
	}
	if st == nil {
		return nil, fmt.Errorf("resolver returned nil storage for %s://%s", req.Provider, req.Bucket)
	}
	presigner, ok := st.(storage.Presigner)
	if !ok {
		return nil, ErrPresignNotSupported
	}
	if _, ok := st.(storage.MetaGetter); !ok {
		return nil, storage.ErrMetaNotSupported // 这次写入能上传，却永远读不出来
	}
	o := &writeOpts{ttl: defaultUploadTTL}
	for _, opt := range opts {
		opt(o)
	}
	if o.ttl <= 0 {
		o.ttl = defaultUploadTTL
	} else if o.ttl < time.Second {
		o.ttl = time.Second // 预签名 API 以整秒为单位
	}

	uuid, err := newUUID()
	if err != nil {
		return nil, fmt.Errorf("generate uuid: %w", err)
	}
	key := objkey.ShardPrefix(req.Shard) + objkey.DeltaPath(req.Catalog, uuid)
	upload, err := presigner.PresignPut(ctx, key, storage.PresignOptions{
		TTL:         o.ttl,
		ContentType: o.contentType,
		UserMetadata: map[string]string{
			metaPath: req.Path, metaMergeType: strconv.Itoa(int(req.MergeType)),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("presign put: %w", err)
	}
	return &WriteHandle{Catalog: req.Catalog, URI: objkey.BuildURI(req.Provider, req.Bucket, key), Upload: upload}, nil
}

// WriteNotify 提交一次写入：在 Redis 里分配一个 tsSeq，并把对象的 URI
// 记录在这个 tsSeq 上。没有存储操作——body 已经在 handle.URI 那里了。
// 一个 handle 只提交一次：响应丢失之后的重试会返回成功，不会追加第二个
// delta，只要这次写入的条目还在 catalog 的日志里。如果 handle 在它的条目
// 被移除之后才 notify——被 RemoveDelta 移除，被一次 Collect 移除，或随
// 它的 catalog 一起被 DeleteCatalog 移除——就会被提交为一次新的写入。
//
// handle 要在 Lake 不信任的客户端手里走一个来回，所以 URI 的对象路径必须
// 是这个 handle 自己的 Catalog 的 delta 路径（catalog、"/"、一个格式正确
// 的 UUID、".dat"）——被篡改的 handle 永远不可能让一个 catalog 的索引
// 指向另一个 catalog 的对象，或指向任何不是 delta 的东西。这次写入做
// 什么，根本不在 handle 里。调用方能不能提交到这个 Catalog，能不能提交到
// URI 里写的 provider 和 bucket，由 HTTP 层决定，在 notify 的时候根据它
// 收到的 handle 来判断。
func (c *Client) WriteNotify(ctx context.Context, h *WriteHandle) error {
	if h == nil {
		return errors.New("nil WriteHandle")
	}
	c.emitEvent(h.Catalog, "WriteNotify", map[string]any{"uri": h.URI})
	provider, bucket, path, err := objkey.ParseURI(h.URI)
	if err != nil {
		return err
	}
	if err := validateTarget(h.Catalog, provider, bucket); err != nil {
		return err
	}
	if !objkey.IsDeltaPath(h.Catalog, path) {
		return fmt.Errorf("handle URI %q is not a delta object of catalog %q", h.URI, h.Catalog)
	}
	_, err = c.idx.Notify(ctx, h.Catalog, h.URI)
	return err
}

// validateTarget 是 NewWriteHandle 和 WriteNotify 都会对一次写入的去向做
// 的检查（handle 是不可信的输入）。
func validateTarget(catalog, provider, bucket string) error {
	if err := utils.ValidateCatalog(catalog); err != nil {
		return err
	}
	if err := utils.ValidateStorageProvider(provider); err != nil {
		return err
	}
	return utils.ValidateStorageBucket(bucket)
}

// newUUID 返回一个 UUID v4，形式是 32 个小写十六进制字符。
func newUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return hex.EncodeToString(b[:]), nil
}
