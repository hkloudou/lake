// Package oss is an Aliyun OSS storage backend. One Client (one region +
// credential set) vends many buckets, each a storage.Storage that also
// presigns, returns metadata and deletes.
//
//	client, err := oss.New(oss.Config{Region: "cn-hangzhou", AccessKey: ak, SecretKey: sk})
//	resolve := func(_ storage.Kind, provider, bucket string) (storage.Storage, error) {
//	    if provider != "oss" { return nil, fmt.Errorf("unknown provider %q", provider) }
//	    return client.Bucket(bucket), nil
//	}
//
// It speaks OSS's HTTP API itself, with the standard library alone: the four
// requests Lake makes are a GET, a PUT, a DELETE and a URL for somebody
// else's PUT, and all four are signed the same way (see sign).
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
	"regexp"
	"strings"
	"time"

	"github.com/hkloudou/lake/v3/storage"
)

// Config is all an OSS provider needs: where its buckets are, and who asks.
// Region is OSS's id of the region, "cn-hangzhou" or "ap-southeast-1". It is
// what a request is signed for, and it is the address too: OSS serves a
// region at oss-{region}.aliyuncs.com, so there is no endpoint to give.
//
// Known and accepted, the price of that one rule:
//   - The finance cloud's hosts are not of that form ("oss-cn-hzfinance",
//     "oss-cn-shanghai-finance-1-pub"), so its regions are not supported.
//   - Since 2025-03-20 OSS refuses data requests at a region's default public
//     host (PublicEndpointForbidden) for accounts that activated OSS from
//     that day on and buckets in mainland China, and asks for a custom domain
//     bound to the bucket. There is none to give here: such an account can
//     use this backend only where Lake reaches the internal host, and its
//     upload URLs do not work.
type Config struct {
	Region    string `json:"region"`
	AccessKey string `json:"accessKey"`
	SecretKey string `json:"secretKey"`
}

// Type opens an OSS provider from settings kept in Redis (lake.Providers):
// a Config as JSON, next to the "type" that names this backend.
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

// Client is a region+credential-scoped OSS handle that vends buckets.
type Client struct {
	region    string
	host      string // where Lake's own requests go: the region's public host, or its internal one
	accessKey string
	secretKey string
	http      *http.Client
}

// requestTTL is how long the URL of a request Lake makes itself stays valid.
// The request is sent at once; the margin is for clocks that disagree.
const requestTTL = 15 * time.Minute

// regionRegex is what an OSS region id is made of. It becomes part of a host
// name, so nothing else may be in it.
var regionRegex = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

// New builds an OSS client. It returns an error only on a malformed config;
// the connection is lazy.
//
// Which network Lake's own requests take is not a setting. Inside Alibaba
// Cloud Function Compute the variable FC_REGION names the function's region;
// when that is the Region, they go to the region's internal host, which only
// that network reaches. Everywhere else they go to the public one. An upload
// URL is for somebody else to use, from wherever they are, so it always
// names the public host (see PresignPut).
func New(cfg Config) (*Client, error) {
	if !regionRegex.MatchString(cfg.Region) || strings.HasPrefix(cfg.Region, "oss-") {
		return nil, fmt.Errorf("oss: Region %q is not a region id such as %q (without \"oss-\" in front of it)", cfg.Region, "cn-hangzhou")
	}
	c := &Client{region: cfg.Region, accessKey: cfg.AccessKey, secretKey: cfg.SecretKey, http: newHTTPClient()}
	c.host = c.publicHost()
	if os.Getenv("FC_REGION") == cfg.Region {
		c.host = "oss-" + cfg.Region + "-internal.aliyuncs.com"
	}
	return c, nil
}

// newHTTPClient is the client every request of one Client goes through.
//
// It follows no redirect. A signed URL is for one address; Go would repeat a
// PUT or a DELETE that is sent elsewhere as a GET there, and that GET's 200
// would pass for the upload or the delete. A redirect is returned as the
// answer it is, which is not a success.
//
// Its transport is Go's default one with room to keep the connections of a
// read. A read fetches a snapshot and up to ten deltas at once, all from one
// bucket, and a bucket is one host; the default keeps two idle connections
// per host, so every read would open nine and close them again, a TCP and a
// TLS handshake each. Here a host may keep as many as the pool holds in all.
// A program that has put a transport of its own in http.DefaultTransport — a
// proxy, tracing — keeps it: that one is used as it is.
func newHTTPClient() *http.Client {
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if d, ok := http.DefaultTransport.(*http.Transport); ok {
		t := d.Clone()
		if t.MaxIdleConnsPerHost = t.MaxIdleConns; t.MaxIdleConnsPerHost <= 0 {
			t.MaxIdleConnsPerHost = 100 // no limit in all: a hundred a host is plenty
		}
		client.Transport = t
	}
	return client
}

// publicHost is where anyone reaches the region.
func (c *Client) publicHost() string { return "oss-" + c.region + ".aliyuncs.com" }

// Bucket returns a bucket-scoped storage.Storage, which is also a
// storage.Presigner, a storage.MetaGetter and a storage.Deleter.
func (c *Client) Bucket(name string) storage.Storage { return &bucket{c: c, name: name} }

type bucket struct {
	c    *Client
	name string
}

// url is the signed URL of one request for the object at path, at host: the
// bucket in front of the host, as OSS addresses buckets. The host is not
// part of what is signed, so the same signature holds at either of them.
func (b *bucket) url(host, method, path string, headers map[string]string, ttl time.Duration) string {
	q := sign(method, b.name, path, b.c.region, b.c.accessKey, b.c.secretKey, headers, ttl, time.Now())
	return "https://" + b.name + "." + host + "/" + escapePath(path) + "?" + q.Encode()
}

// do sends one request and returns its response when OSS did what was asked.
// Every other answer comes back as an *Error.
//
// OSS says so with one status for each request, done: 200 for a whole object
// and for a PUT, 204 for a DELETE, the ones its own SDK takes. No other 2xx
// counts. A 206 is a part of the object: read as all of it, the part would
// be merged, and saved as the catalog's snapshot.
func (b *bucket) do(ctx context.Context, method, path string, body []byte, done int) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, b.url(b.c.host, method, path, nil, requestTTL), bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("oss: %s %s: %w", strings.ToLower(method), path, err)
	}
	resp, err := b.c.http.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err // without the URL, which carries the signature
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

// Error is OSS refusing a request: its HTTP status, and the code and message
// of its answer.
type Error struct {
	Status    int    `xml:"-"`
	Code      string `xml:"Code"`
	Message   string `xml:"Message"`
	RequestID string `xml:"RequestId"`
}

func (e *Error) Error() string {
	if e.Code == "" {
		// Not OSS's answer: a proxy or a gateway on the way said it.
		return fmt.Sprintf("%d %s, and no OSS error in the answer", e.Status, http.StatusText(e.Status))
	}
	return fmt.Sprintf("%s: %s (status %d, request %s)", e.Code, e.Message, e.Status, e.RequestID)
}

func (b *bucket) Get(ctx context.Context, path string) ([]byte, error) {
	data, _, err := b.GetWithMeta(ctx, path)
	return data, err
}

// GetWithMeta is one GET: OSS returns an object's user metadata as
// x-oss-meta-* headers of the same response that carries its body.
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

// metaNameRegex is what OSS takes as the name of a piece of user metadata.
var metaNameRegex = regexp.MustCompile(`^[a-z0-9-]+$`)

// headerValue reports whether s can be the value of a header: no control
// character, a line break above all.
func headerValue(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return false
		}
	}
	return true
}

// metaPrefix is what OSS puts in front of a user metadata key, in a request
// header and in a response header alike.
const metaPrefix = "x-oss-meta-"

func (b *bucket) Put(ctx context.Context, path string, data []byte) error {
	resp, err := b.do(ctx, http.MethodPut, path, data, http.StatusOK)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// Delete removes the object. OSS answers a delete of a missing object like
// any other, and a NoSuchKey answer is taken the same way: the object is not
// there, which is what was asked for. Every other failure — AccessDenied,
// NoSuchBucket, the network — is returned.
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

// PresignPut signs a PUT URL. UserMetadata is baked into the signature, so the
// client MUST send the listed headers verbatim, and the object is stored
// with exactly that metadata: it is where a delta's field path and merge
// type live.
//
// The URL is signed with x-oss-forbid-overwrite, so the object can be created
// exactly once: the URL stays valid for its TTL, and without this a second
// PUT could rewrite the body of a delta the index already references. A
// client whose upload retry gets 409 FileAlreadyExists should treat it as
// success (an earlier attempt landed) and proceed to WriteNotify.
//
// Known and accepted: OSS ignores x-oss-forbid-overwrite on a bucket whose
// versioning is enabled or suspended, so there a second PUT does rewrite
// the body. A bucket that holds deltas must never have had versioning
// turned on; that is a rule for whoever sets the bucket up, and Lake does
// not ask OSS about it. The body is not signed either (UNSIGNED-PAYLOAD),
// as in every presigned upload: the header is the whole of the protection.
//
// The URL names the region's public host, whichever host Lake's own
// requests go to: it is handed to a client, and a client is anywhere.
func (b *bucket) PresignPut(_ context.Context, path string, opts storage.PresignOptions) (storage.PresignedUpload, error) {
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	if ttl < time.Second {
		ttl = time.Second // whole seconds are signed; less would be a URL already expired
	}
	if ttl > 7*24*time.Hour {
		return storage.PresignedUpload{}, fmt.Errorf("oss: a signed URL is valid for seven days at most, not %v", ttl)
	}
	// What is signed here is sent as headers, one line each. A value with a
	// line break in it would be signed as a header of its own — an
	// "x-oss-copy-source", say — and whoever holds the URL could then send
	// that header with Lake's signature on it. No header can hold one, so
	// such a value is refused; and so is a metadata name that is not one.
	headers := map[string]string{"x-oss-forbid-overwrite": "true"}
	if opts.ContentType != "" {
		if !headerValue(opts.ContentType) {
			return storage.PresignedUpload{}, fmt.Errorf("oss: the content type %q cannot be a header's value", opts.ContentType)
		}
		headers["Content-Type"] = opts.ContentType
	}
	for k, v := range opts.UserMetadata {
		if k = strings.ToLower(k); !metaNameRegex.MatchString(k) || !headerValue(v) {
			return storage.PresignedUpload{}, fmt.Errorf("oss: user metadata %q=%q: a name is lower-case letters, digits and \"-\", a value has no control character", k, v)
		}
		headers[metaPrefix+k] = v
	}
	return storage.PresignedUpload{URL: b.url(b.c.publicHost(), http.MethodPut, path, headers, ttl), Method: "PUT", Headers: headers}, nil
}
