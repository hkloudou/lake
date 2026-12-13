// Package oss 是阿里云 OSS 的存储后端。一个 Client（一个地域加一组凭证）可以
// 给出多个 bucket，每个 bucket 都是一个 storage.Storage，同时还能预签名、
// 返回元数据和删除。
//
//	client, err := oss.New(oss.Config{Region: "cn-hangzhou", AccessKey: ak, SecretKey: sk})
//	resolve := func(_ storage.Kind, provider, bucket string) (storage.Storage, error) {
//	    if provider != "oss" { return nil, fmt.Errorf("unknown provider %q", provider) }
//	    return client.Bucket(bucket), nil
//	}
//
// 它不带 SDK，自己直接使用 OSS 的 HTTP API：Lake 发出的四种请求是一个 GET、
// 一个 PUT、一个 DELETE，以及一个给别人做 PUT 用的 URL。这四种都是预签名
// 请求——OSS 的签名版本 4，放在 URL 里携带——签名由
// github.com/hkloudou/osssign 来做：给哪个地址签、签进哪些请求头、什么样的
// 输入会被拒绝，都以它为准。
package oss

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/hkloudou/lake/v3/storage"
	"github.com/hkloudou/osssign"
)

// Config 是一个 OSS provider 所需的全部：它的 bucket 在哪里，以及由谁来请求。
// Region 是 OSS 给地域定的 ID，如 "cn-hangzhou" 或 "ap-southeast-1"。请求是
// 针对它签名的，它同时也是地址：OSS 在 oss-{region}.aliyuncs.com 上为一个地域
// 提供服务，所以没有 endpoint 要填。
//
// 已知并接受，这是这一条规则的代价：
//   - 金融云的主机名不是这种形式（"oss-cn-hzfinance"、
//     "oss-cn-shanghai-finance-1-pub"），所以不支持它的地域。
//   - 自 2025-03-20 起，对于从那天起开通 OSS 的账号和位于中国内地的 bucket，
//     OSS 拒绝发往地域默认公网主机的数据请求（PublicEndpointForbidden），
//     并要求使用绑定到该 bucket 的自定义域名。这里没有地方可以填这个域名：
//     这样的账号只能在 Lake 能访问内网主机的地方使用本后端，而且它的上传 URL
//     不能用。
type Config struct {
	Region    string `json:"region"`
	AccessKey string `json:"accessKey"`
	SecretKey string `json:"secretKey"`
}

// Type 根据保存在 Redis 里的设置（lake.Providers）打开一个 OSS provider：
// 设置是一个 JSON 形式的 Config，旁边还有指明本后端的 "type"。
//
//	{"type":"oss","region":"cn-hangzhou","accessKey":"…","secretKey":"…"}
var Type = storage.ProviderType{Name: "oss", Open: func(settings []byte) (func(bucket string) storage.Storage, error) {
	var cfg Config
	if err := json.Unmarshal(settings, &cfg); err != nil {
		return nil, fmt.Errorf("oss: settings: %w", err)
	}
	if cfg.Region == "" || cfg.AccessKey == "" || cfg.SecretKey == "" {
		return nil, errors.New("oss: settings need a region, an accessKey and a secretKey")
	}
	c, err := New(cfg)
	if err != nil {
		return nil, err
	}
	return c.Bucket, nil
}}

// Client 是限定在一个地域和一组凭证上的 OSS 句柄，由它给出各个 bucket。
type Client struct {
	cfg      osssign.Config
	internal bool // Lake 自己的请求发往该地域的内网主机，而不是公网主机
	http     *http.Client
}

// requestTTL 是 Lake 自己发出的请求的 URL 保持有效的时长。请求是立刻发出的；
// 留出的余量是为了应对时钟不一致。
const requestTTL = 15 * time.Minute

// New 构建一个 OSS 客户端。只有配置格式不对时它才返回错误；连接是延迟建立的。
// 格式对不对由签名的一方说了算，所以这里用这份配置试签一次：不是地域 ID 的
// Region（它会成为主机名的一部分）、空的或不能用的密钥，都在这里被拒绝，而
// 不是等到第一个请求。
//
// Lake 自己的请求走哪个网络不是一项设置。在阿里云函数计算里，变量 FC_REGION
// 给出函数所在的地域；当它就是 Region 时，这些请求发往该地域的内网主机，只有
// 那个网络能访问它。在其他任何地方，它们都发往公网主机。上传 URL 是给别人
// 用的，对方可能在任何地方，所以它写的总是公网主机（见 PresignPut）。
func New(cfg Config) (*Client, error) {
	c := &Client{
		cfg:  osssign.Config{Region: cfg.Region, AccessKey: cfg.AccessKey, SecretKey: cfg.SecretKey},
		http: newHTTPClient(),
	}
	if _, err := osssign.Sign(http.MethodGet, c.cfg, "bucket", "key"); err != nil {
		return nil, fmt.Errorf("oss: %w", err)
	}
	c.internal = os.Getenv("FC_REGION") == cfg.Region
	return c, nil
}

// newHTTPClient 是一个 Client 的每个请求都要经过的客户端。
//
// 它不跟随任何重定向。一个签名 URL 只对应一个地址；被转往别处的 PUT 或
// DELETE，Go 会在那里改用 GET 重发，而那个 GET 的 200 会被当成上传或删除的
// 应答。重定向就按它本来的样子作为应答返回，而它不算成功。
//
// 它的 transport 是 Go 的默认 transport，只是留出了保留一次读取所用连接的
// 余地。一次读取会同时取一个快照和最多十个 delta，全都来自同一个 bucket，而
// 一个 bucket 就是一个主机；默认 transport 对每个主机保留两个空闲连接，所以
// 每次读取都要新开九个连接再把它们关掉，每个都要做一次 TCP 握手和一次 TLS
// 握手。在这里，一个主机能保留的连接数和整个连接池总共能容纳的一样多。在
// http.DefaultTransport 里放了自己的 transport（代理、追踪）的程序可以继续
// 用它：那个 transport 会被原样使用。
func newHTTPClient() *http.Client {
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if d, ok := http.DefaultTransport.(*http.Transport); ok {
		t := d.Clone()
		if t.MaxIdleConnsPerHost = t.MaxIdleConns; t.MaxIdleConnsPerHost <= 0 {
			t.MaxIdleConnsPerHost = 100 // 总数不设上限：每个主机一百个足够了
		}
		client.Transport = t
	}
	return client
}

// Bucket 返回一个限定在单个 bucket 上的 storage.Storage，它同时也是
// storage.Presigner、storage.MetaGetter 和 storage.Deleter。
func (c *Client) Bucket(name string) storage.Storage { return &bucket{c: c, name: name} }

type bucket struct {
	c    *Client
	name string
}

// do 发送一个请求，并在 OSS 做了所要求的事时返回它的响应。其他任何应答都以
// *Error 的形式返回。
//
// OSS 对每种请求都用一个状态码来表示这一点，即 done：整个对象是 200，PUT 也是
// 200，DELETE 是 204，也就是它自己的 SDK 接受的那些。其他 2xx 都不算。206 是
// 对象的一部分：如果把它当作整个对象来读，这一部分就会被合并，并保存为
// catalog 的快照。
func (b *bucket) do(ctx context.Context, method, path string, body []byte, done int) (*http.Response, error) {
	opts := []osssign.Option{osssign.WithTTL(requestTTL)}
	if b.c.internal {
		opts = append(opts, osssign.WithInternal())
	}
	signed, err := osssign.Sign(method, b.c.cfg, b.name, path, opts...)
	if err != nil {
		return nil, fmt.Errorf("oss: %s %s: %w", strings.ToLower(method), path, err)
	}
	req, err := signed.NewRequest(ctx, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("oss: %s %s: %w", strings.ToLower(method), path, err)
	}
	resp, err := b.c.http.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err // 去掉 URL，因为它带着签名
		}
		return nil, fmt.Errorf("oss: %s %s: %w", strings.ToLower(method), path, err)
	}
	if resp.StatusCode == done {
		return resp, nil
	}
	defer resp.Body.Close()
	refused := &Error{Status: resp.StatusCode}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	_ = xml.Unmarshal(raw, refused)
	return nil, fmt.Errorf("oss: %s %s: %w", strings.ToLower(method), path, refused)
}

// Error 是 OSS 对一个请求的拒绝：它的 HTTP 状态码，以及它的应答里的错误码和
// 消息。
type Error struct {
	Status    int    `xml:"-"`
	Code      string `xml:"Code"`
	Message   string `xml:"Message"`
	RequestID string `xml:"RequestId"`
}

func (e *Error) Error() string {
	if e.Code == "" {
		// 不是 OSS 的应答：是途中的代理或网关说的。
		return fmt.Sprintf("%d %s, and no OSS error in the answer", e.Status, http.StatusText(e.Status))
	}
	return fmt.Sprintf("%s: %s (status %d, request %s)", e.Code, e.Message, e.Status, e.RequestID)
}

func (b *bucket) Get(ctx context.Context, path string) ([]byte, error) {
	data, _, err := b.GetWithMeta(ctx, path)
	return data, err
}

// GetWithMeta 是一个 GET：OSS 把对象的用户元数据作为 x-oss-meta-* 响应头
// 返回，就在携带其 body 的同一个响应里。
func (b *bucket) GetWithMeta(ctx context.Context, path string) ([]byte, map[string]string, error) {
	resp, err := b.do(ctx, http.MethodGet, path, nil, http.StatusOK)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, fmt.Errorf("oss: get %s: %w", path, err)
	}
	meta := map[string]string{}
	for name, values := range resp.Header {
		if key, ok := strings.CutPrefix(strings.ToLower(name), metaPrefix); ok && len(values) > 0 {
			meta[key] = values[0]
		}
	}
	return data, meta, nil
}

// metaPrefix 是 OSS 加在用户元数据键前面的前缀，在请求头和响应头里都一样。
const metaPrefix = "x-oss-meta-"

func (b *bucket) Put(ctx context.Context, path string, data []byte) error {
	resp, err := b.do(ctx, http.MethodPut, path, data, http.StatusOK)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// Delete 删除对象。对不存在的对象的删除，OSS 的应答和其他删除一样；
// NoSuchKey 应答也同样对待：对象不在那里，而这正是所要求的结果。其他任何
// 失败——AccessDenied、NoSuchBucket、网络——都会被返回。
func (b *bucket) Delete(ctx context.Context, path string) error {
	resp, err := b.do(ctx, http.MethodDelete, path, nil, http.StatusNoContent)
	var refused *Error
	if errors.As(err, &refused) && refused.Status == http.StatusNotFound && refused.Code == "NoSuchKey" {
		return nil
	}
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// PresignPut 签出一个 PUT URL。UserMetadata 被固化在签名里，所以客户端必须
// 原样发送列出的这些请求头，对象也就恰好带着这些元数据保存：delta 的字段路径
// 和合并类型就存放在这里。
//
// URL 签名时带上了 x-oss-forbid-overwrite，所以对象恰好只能被创建一次：URL
// 在它的 TTL 内一直有效，如果没有这一条，第二次 PUT 就可能改写索引已经引用的
// delta 的 body。客户端重试上传时如果得到 409 FileAlreadyExists，应当把它当作
// 成功（之前的某次尝试已经落地），然后继续调用 WriteNotify。
//
// 已知并接受：在版本控制处于开启或暂停状态的 bucket 上，OSS 会忽略
// x-oss-forbid-overwrite，所以在那里第二次 PUT 确实会改写 body。存放 delta 的
// bucket 必须从未开启过版本控制；这是给配置 bucket 的人的规则，Lake 不会就此
// 去问 OSS。body 也没有被签名（UNSIGNED-PAYLOAD），每个预签名上传都是如此：
// 这个请求头就是全部的保护。
//
// 什么能签进去由 osssign 决定，不合格的会被拒绝：元数据的名称由字母、数字和
// "-" 组成（按小写签），元数据的值和 Content-Type 只能是可打印的 ASCII、首尾
// 没有空格，TTL 最长七天。这里被签名的内容会作为请求头发送，每个占一行；带
// 换行的值会被签成一个独立的请求头——比如 "x-oss-copy-source"——于是拿到 URL
// 的人就能带着 Lake 的签名发送那个请求头，所以这样的值签不出来。Lake 自己
// 签进去的字段路径和合并类型都在这个范围之内。
//
// URL 写的是该地域的公网主机，不管 Lake 自己的请求发往哪个主机：它是交给
// 客户端的，而客户端可能在任何地方。
func (b *bucket) PresignPut(_ context.Context, path string, opts storage.PresignOptions) (storage.PresignedUpload, error) {
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = osssign.DefaultTTL
	}
	if ttl < time.Second {
		ttl = time.Second // 签名用的是整秒；不足一秒就成了一个已经过期的 URL
	}
	sign := []osssign.Option{osssign.WithTTL(ttl), osssign.WithForbidOverwrite()}
	if opts.ContentType != "" {
		sign = append(sign, osssign.WithContentType(opts.ContentType))
	}
	for k, v := range opts.UserMetadata {
		sign = append(sign, osssign.WithMeta(k, v))
	}
	signed, err := osssign.Sign(http.MethodPut, b.c.cfg, b.name, path, sign...)
	if err != nil {
		return storage.PresignedUpload{}, fmt.Errorf("oss: presign %s: %w", path, err)
	}
	return storage.PresignedUpload{URL: signed.URL, Method: signed.Method, Headers: signed.Headers}, nil
}
