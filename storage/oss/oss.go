// Package oss is an Aliyun OSS storage backend. One Client (one endpoint +
// credential set) vends many buckets, each a storage.Storage that also
// presigns, returns metadata and deletes.
//
//	client, err := oss.New(oss.Config{Endpoint: "oss-cn-hangzhou", AccessKey: ak, SecretKey: sk})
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
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/hkloudou/lake/v3/storage"
)

type Config struct {
	Endpoint  string `json:"endpoint"` // e.g. "oss-cn-hangzhou" or a full https URL
	AccessKey string `json:"accessKey"`
	SecretKey string `json:"secretKey"`
	Internal  bool   `json:"internal"` // append "-internal" to a region-shorthand endpoint (the region's internal network)
	// Region is what requests are signed for, e.g. "cn-hangzhou". It is read
	// from an endpoint that names one, as OSS's own do; say it for an
	// endpoint that does not, such as a domain of your own.
	Region string `json:"region,omitempty"`
}

// Type opens an OSS provider from settings kept in Redis (lake.Providers):
// a Config as JSON, next to the "type" that names this backend.
//
//	{"type":"oss","endpoint":"oss-cn-hangzhou","accessKey":"…","secretKey":"…"}
var Type = storage.ProviderType{Name: "oss", Open: func(settings []byte) (func(bucket string) storage.Storage, error) {
	var cfg Config
	if err := json.Unmarshal(settings, &cfg); err != nil {
		return nil, fmt.Errorf("oss: settings: %w", err)
	}
	if cfg.Endpoint == "" || cfg.AccessKey == "" || cfg.SecretKey == "" {
		return nil, errors.New("oss: settings need an endpoint, an accessKey and a secretKey")
	}
	c, err := New(cfg)
	if err != nil {
		return nil, err
	}
	return c.Bucket, nil
}}

// Client is an endpoint+credential-scoped OSS handle that vends buckets.
type Client struct {
	scheme, host string // of the endpoint: "https", "oss-cn-hangzhou.aliyuncs.com"
	pathStyle    bool   // the host is an address, not a name: the bucket goes into the path
	region       string
	accessKey    string
	secretKey    string
	http         *http.Client
}

// requestTTL is how long the URL of a request Lake makes itself stays valid.
// The request is sent at once; the margin is for clocks that disagree.
const requestTTL = 15 * time.Minute

// New builds an OSS client. It returns an error only on malformed config; the
// connection is lazy.
//
// Endpoint forms: a region shorthand ("oss-cn-hangzhou" — Internal and
// FC_REGION handling apply, ".aliyuncs.com" is appended), a full host
// ("oss-cn-hangzhou-internal.aliyuncs.com"), or a full URL. Internal=true is
// only meaningful with the shorthand — combined with a host/URL it would
// have to rewrite an address the caller already spelled out, so that
// combination is rejected loudly instead of minting a host that fails DNS
// on the first request.
//
// FC_REGION: inside Alibaba Cloud Function Compute that variable names the
// function's region. When a shorthand endpoint names the same region, the
// internal endpoint is used without setting Internal. Presigned URLs carry
// the host the client was built with, internal or not.
func New(cfg Config) (*Client, error) {
	endpoint := cfg.Endpoint
	switch {
	case strings.HasPrefix(endpoint, "http://"), strings.HasPrefix(endpoint, "https://"):
		if cfg.Internal && !strings.Contains(endpoint, "-internal") {
			return nil, fmt.Errorf("oss: Internal requires the region-shorthand Endpoint (e.g. %q); bake \"-internal\" into the full URL %q instead", "oss-cn-hangzhou", cfg.Endpoint)
		}
	case strings.Contains(endpoint, "."):
		// Full host without a scheme — never re-suffix ".aliyuncs.com".
		if cfg.Internal && !strings.Contains(endpoint, "-internal") {
			return nil, fmt.Errorf("oss: Internal requires the region-shorthand Endpoint (e.g. %q); bake \"-internal\" into the host %q instead", "oss-cn-hangzhou", cfg.Endpoint)
		}
		endpoint = "https://" + endpoint
	default:
		// Region shorthand.
		if !strings.Contains(endpoint, "-internal") {
			if cfg.Internal {
				endpoint += "-internal"
			} else if r := os.Getenv("FC_REGION"); r != "" && endpoint == "oss-"+r {
				endpoint += "-internal"
			}
		}
		endpoint = "https://" + endpoint + ".aliyuncs.com"
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("oss: endpoint %q is not a host or a URL", cfg.Endpoint)
	}
	region := cfg.Region
	if region == "" {
		// "oss-cn-hangzhou-internal.aliyuncs.com" is in the region "cn-hangzhou".
		name, _, _ := strings.Cut(u.Hostname(), ".")
		name, isOSS := strings.CutPrefix(name, "oss-")
		// "oss-accelerate" is an endpoint of every region and names none.
		if region = strings.TrimSuffix(name, "-internal"); !isOSS || region == "" || strings.HasPrefix(region, "accelerate") {
			return nil, fmt.Errorf("oss: the endpoint %q does not name its region; set Region", cfg.Endpoint)
		}
	}
	return &Client{
		scheme: u.Scheme, host: u.Host,
		pathStyle: net.ParseIP(u.Hostname()) != nil || u.Hostname() == "localhost",
		region:    region, accessKey: cfg.AccessKey, secretKey: cfg.SecretKey,
		http: &http.Client{},
	}, nil
}

// Bucket returns a bucket-scoped storage.Storage, which is also a
// storage.Presigner, a storage.MetaGetter and a storage.Deleter.
func (c *Client) Bucket(name string) storage.Storage { return &bucket{c: c, name: name} }

type bucket struct {
	c    *Client
	name string
}

// url is the signed URL of one request for the object at path: the bucket in
// front of the host, as OSS addresses buckets, or in the path when the
// endpoint is an address.
func (b *bucket) url(method, path string, headers map[string]string, ttl time.Duration) string {
	q := sign(method, b.name, path, b.c.region, b.c.accessKey, b.c.secretKey, headers, ttl, time.Now())
	if b.c.pathStyle {
		return b.c.scheme + "://" + b.c.host + "/" + b.name + "/" + escapePath(path) + "?" + q.Encode()
	}
	return b.c.scheme + "://" + b.name + "." + b.c.host + "/" + escapePath(path) + "?" + q.Encode()
}

// do sends one request and returns its response when OSS accepted it. What
// OSS refuses comes back as an *Error.
func (b *bucket) do(ctx context.Context, method, path string, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, b.url(method, path, nil, requestTTL), bytes.NewReader(body))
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
	if resp.StatusCode/100 == 2 {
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
	return fmt.Sprintf("%s: %s (status %d, request %s)", e.Code, e.Message, e.Status, e.RequestID)
}

func (b *bucket) Get(ctx context.Context, path string) ([]byte, error) {
	data, _, err := b.GetWithMeta(ctx, path)
	return data, err
}

// GetWithMeta is one GET: OSS returns an object's user metadata as
// x-oss-meta-* headers of the same response that carries its body.
func (b *bucket) GetWithMeta(ctx context.Context, path string) ([]byte, map[string]string, error) {
	resp, err := b.do(ctx, http.MethodGet, path, nil)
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

// metaPrefix is what OSS puts in front of a user metadata key, in a request
// header and in a response header alike.
const metaPrefix = "x-oss-meta-"

func (b *bucket) Put(ctx context.Context, path string, data []byte) error {
	resp, err := b.do(ctx, http.MethodPut, path, data)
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
	resp, err := b.do(ctx, http.MethodDelete, path, nil)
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
	headers := map[string]string{"x-oss-forbid-overwrite": "true"}
	if opts.ContentType != "" {
		headers["Content-Type"] = opts.ContentType
	}
	for k, v := range opts.UserMetadata {
		headers[metaPrefix+strings.ToLower(k)] = v
	}
	return storage.PresignedUpload{URL: b.url(http.MethodPut, path, headers, ttl), Method: "PUT", Headers: headers}, nil
}
