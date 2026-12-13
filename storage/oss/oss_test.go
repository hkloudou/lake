package oss

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/storage"
	"github.com/hkloudou/osssign"
)

// TestPresignPut_ForbidsOverwrite：签名 URL 必须把 x-oss-forbid-overwrite
// 固定进去，这样一次预签名的 PUT 只能创建它的对象一次；这个请求头也必须交给
// 客户端（它是签名的一部分）。签名是纯本地计算，所以这个测试不需要网络。
func TestPresignPut_ForbidsOverwrite(t *testing.T) {
	c, err := New(Config{Region: "cn-hangzhou", AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	up, err := c.Bucket("bkt").(storage.Presigner).PresignPut(context.Background(), "users/x.dat",
		storage.PresignOptions{UserMetadata: map[string]string{"path": "/profile"}})
	if err != nil {
		t.Fatal(err)
	}
	if up.Headers["x-oss-forbid-overwrite"] != "true" {
		t.Fatalf("headers = %v, want x-oss-forbid-overwrite=true", up.Headers)
	}
	if up.Headers["x-oss-meta-path"] != "/profile" || up.Method != "PUT" || !strings.Contains(up.URL, "x-oss-signature=") || !strings.Contains(up.URL, "x-oss-signature-version=OSS4-HMAC-SHA256") {
		t.Fatalf("unexpected presign result: %+v", up)
	}
}

// toFake 不管请求写的是哪个主机，都把它发给假服务器，并把主机名留在 Host
// 请求头里：OSS 和假服务器都是从那里读出 bucket 的。
type toFake struct {
	server  *url.URL
	through http.RoundTripper // nil：Go 的默认 transport
}

func (f toFake) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Host = r.URL.Host
	r.URL.Scheme, r.URL.Host = f.server.Scheme, f.server.Host
	if f.through != nil {
		return f.through.RoundTrip(r)
	}
	return http.DefaultTransport.RoundTrip(r)
}

// signatureOf 是按一个请求到达时的样子、用地域 "cn-test" 的密钥重新算出的
// 签名：到达的 Content-Type 和每个 x-oss-* 请求头都算在里面，OSS 也是这样
// 算的。算不出签名的请求——带着一个这里不认识的 x-oss-* 请求头，或者时刻和
// 有效期读不出来——得到空串，它和任何签名都不相等。
func signatureOf(r *http.Request) string {
	q := r.URL.Query()
	bucket, _, _ := strings.Cut(r.Host, ".")
	at, _ := time.Parse("20060102T150405Z", q.Get("x-oss-date"))
	ttl, _ := time.ParseDuration(q.Get("x-oss-expires") + "s")
	if at.IsZero() {
		return ""
	}
	opts := []osssign.Option{osssign.WithNow(at), osssign.WithTTL(ttl)}
	for name, values := range r.Header {
		switch name = strings.ToLower(name); {
		case name == "x-oss-forbid-overwrite" && values[0] == "true":
			opts = append(opts, osssign.WithForbidOverwrite())
		case name == "content-type":
			opts = append(opts, osssign.WithContentType(values[0]))
		case strings.HasPrefix(name, "x-oss-meta-"):
			opts = append(opts, osssign.WithMeta(strings.TrimPrefix(name, "x-oss-meta-"), values[0]))
		case strings.HasPrefix(name, "x-oss-"):
			return ""
		}
	}
	signed, err := osssign.Sign(r.Method, osssign.Config{Region: "cn-test", AccessKey: "ak", SecretKey: "sk"}, bucket, strings.TrimPrefix(r.URL.Path, "/"), opts...)
	if err != nil {
		return ""
	}
	u, err := url.Parse(signed.URL)
	if err != nil {
		return ""
	}
	return u.Query().Get("x-oss-signature")
}

// fakeOSS 是地域 "cn-test" 的一个 Client，它的请求，以及任何使用它的 http
// 客户端的人发出的请求，都会到达一个按 OSS 的方式应答的服务器。这个服务器先
// 检查每个请求的签名——签名是根据到达时的请求算出来的，所以没有带上被签名
// 内容的请求会被拒绝，就像 OSS 会拒绝它一样。然后：PUT 的内容会被保存，
// 对某个对象的 DELETE 会得到应答，GET 返回之前 put 进去的内容，或者返回一个
// 对象，它的用户元数据以 x-oss-meta-* 响应头的形式给出，旁边还有 OSS 自己的
// 响应头。
func fakeOSS(t *testing.T) *Client {
	t.Helper()
	fail := func(w http.ResponseWriter, status int, code string) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(status)
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message><RequestId>1</RequestId><HostId>h</HostId></Error>`, code, code)
	}
	var mu sync.Mutex
	put := map[string]http.Header{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bucket, _, _ := strings.Cut(r.Host, ".")
		object := r.Host + r.URL.Path
		if want := signatureOf(r); want == "" || r.URL.Query().Get("x-oss-signature") != want {
			fail(w, http.StatusForbidden, "SignatureDoesNotMatch")
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodPut && r.Header.Get("x-oss-forbid-overwrite") == "true" && put[object] != nil:
			fail(w, http.StatusConflict, "FileAlreadyExists")
		case r.Method == http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			kept := http.Header{"Body": {string(body)}}
			for name, values := range r.Header {
				if strings.HasPrefix(strings.ToLower(name), "x-oss-meta-") {
					kept[name] = values
				}
			}
			put[object] = kept
		case r.Method == http.MethodGet && put[object] != nil:
			for name, values := range put[object] {
				if name != "Body" {
					w.Header()[name] = values
				}
			}
			fmt.Fprint(w, put[object].Get("Body"))
		case r.Method == http.MethodDelete && bucket == "nobucket":
			fail(w, http.StatusNotFound, "NoSuchBucket")
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/denied.dat"):
			fail(w, http.StatusForbidden, "AccessDenied")
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/nosuchkey.dat"):
			fail(w, http.StatusNotFound, "NoSuchKey")
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent) // OSS 的应答就是这个，不管对象在不在
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/delta.dat"):
			w.Header().Set("x-oss-meta-path", "/profile")
			w.Header().Set("X-Oss-Meta-Merge-Type", "2")
			w.Header().Set("x-oss-request-id", "1")
			w.Header().Set("x-oss-object-type", "Normal")
			fmt.Fprint(w, `{"a":1}`)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, ".snap"):
			fmt.Fprint(w, `{"doc":true}`)
		case r.Method == http.MethodGet:
			fail(w, http.StatusNotFound, "NoSuchKey")
		default:
			fail(w, http.StatusBadRequest, "Unexpected")
		}
	}))
	t.Cleanup(srv.Close)
	c, err := New(Config{Region: "cn-test", AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	server, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	c.http = &http.Client{Transport: toFake{server: server}}
	return c
}

// TestRequestsCarryWhatWasSigned 对着一个会检查签名的服务器走完全程：Lake
// 自己的 PUT 和 GET，以及像客户端那样通过预签名 URL 做的一次上传。带着签名时
// 所用的请求头，上传会被接受，元数据得以保留，而且不能重复；缺少或改动了
// 某个请求头，上传就会被拒绝——正因如此，delta 的元数据才是客户端无法改动
// 的东西。
func TestRequestsCarryWhatWasSigned(t *testing.T) {
	c := fakeOSS(t)
	ctx, b := context.Background(), c.Bucket("bkt")

	if err := b.Put(ctx, "acme/.common/c42/orders/1700000000_5.snap", []byte(`{"doc":1}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got, err := b.Get(ctx, "acme/.common/c42/orders/1700000000_5.snap"); err != nil || string(got) != `{"doc":1}` {
		t.Fatalf("Get = %q, %v", got, err)
	}

	const path = "e853~/acme/.common/c42/orders/0123456789abcdef0123456789abcdef.dat"
	up, err := b.(storage.Presigner).PresignPut(ctx, path, storage.PresignOptions{
		ContentType:  "application/json",
		UserMetadata: map[string]string{"path": "/profile/name_$1", "merge-type": "2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	upload := func(headers map[string]string) int {
		t.Helper()
		req, _ := http.NewRequestWithContext(ctx, up.Method, up.URL, strings.NewReader(`{"a":1}`))
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := c.http.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	without, changed := map[string]string{}, map[string]string{}
	for k, v := range up.Headers {
		changed[k] = v
		if k != "x-oss-meta-path" {
			without[k] = v
		}
	}
	changed["x-oss-meta-path"] = "/"
	if status := upload(without); status != http.StatusForbidden {
		t.Errorf("an upload without a signed header got %d, want 403", status)
	}
	if status := upload(changed); status != http.StatusForbidden {
		t.Errorf("an upload with a changed path got %d, want 403", status)
	}
	if status := upload(up.Headers); status != http.StatusOK {
		t.Fatalf("the upload got %d, want 200", status)
	}
	if status := upload(up.Headers); status != http.StatusConflict {
		t.Errorf("a second upload got %d, want 409", status)
	}
	data, meta, err := b.(storage.MetaGetter).GetWithMeta(ctx, path)
	if err != nil || string(data) != `{"a":1}` || len(meta) != 2 || meta["path"] != "/profile/name_$1" || meta["merge-type"] != "2" {
		t.Fatalf("GetWithMeta = %q, %v, %v", data, meta, err)
	}
}

// TestNew_Region：一个 Client 对应一个地域，用它的 ID 指明。这个 ID 就是
// 地址——bucket 写在 oss-{region}.aliyuncs.com 前面，走 https——也是请求
// 签名时所针对的东西。任何不是 ID 的东西都会被拒绝，尤其是以前写 endpoint
// 的那种写法。
func TestNew_Region(t *testing.T) {
	t.Setenv("FC_REGION", "") // 不管运行测试的机器上它是什么值
	for _, region := range []string{"cn-hangzhou", "ap-southeast-1", "us-west-1", "cn-north-2-gov-1"} {
		c, err := New(Config{Region: region, AccessKey: "ak", SecretKey: "sk"})
		if err != nil {
			t.Errorf("region %q: %v", region, err)
			continue
		}
		up, err := c.Bucket("bkt").(storage.Presigner).PresignPut(context.Background(), "a/b.dat", storage.PresignOptions{})
		if want := "https://bkt.oss-" + region + ".aliyuncs.com/a/b.dat?"; err != nil || !strings.HasPrefix(up.URL, want) {
			t.Errorf("region %q: URL %s, %v; want it to begin with %s", region, up.URL, err, want)
		} else if !strings.Contains(up.URL, "%2F"+region+"%2Foss%2Faliyun_v4_request") {
			t.Errorf("region %q: URL %s is not signed for the region", region, up.URL)
		}
	}
	for _, region := range []string{
		"", "oss-cn-hangzhou", "oss-cn-hangzhou-internal", "oss-cn-hangzhou.aliyuncs.com",
		"https://oss-cn-hangzhou.aliyuncs.com", "cn-hangzhou.example.com", "127.0.0.1:9000",
		"CN-Hangzhou", "cn hangzhou", "cn_hangzhou", "cn-hangzhou-", "-cn-hangzhou", "cn--hangzhou", "cn-hangzhou/x",
	} {
		if _, err := New(Config{Region: region, AccessKey: "ak", SecretKey: "sk"}); err == nil {
			t.Errorf("region %q was accepted", region)
		}
	}
}

// TestDelete_OnlyAMissingObjectIsNotAFailure：当 OSS 删除了对象，或者 OSS
// 说对象不在那里时，删除算成功。其他任何应答都是错误——尤其是 bucket
// 不存在，它看起来相似，意思却相反：请求根本没有到达对象本该在的地方。
func TestDelete_OnlyAMissingObjectIsNotAFailure(t *testing.T) {
	c := fakeOSS(t)
	ctx := context.Background()
	del := func(bucket, path string) error { return c.Bucket(bucket).(storage.Deleter).Delete(ctx, path) }

	for _, path := range []string{"users/there.dat", "users/nosuchkey.dat"} {
		if err := del("bkt", path); err != nil {
			t.Errorf("Delete(%s) = %v, want success", path, err)
		}
	}
	if err := del("bkt", "users/denied.dat"); err == nil || !strings.Contains(err.Error(), "AccessDenied") {
		t.Errorf("Delete without permission = %v, want the AccessDenied error", err)
	}
	if err := del("nobucket", "users/there.dat"); err == nil || !strings.Contains(err.Error(), "NoSuchBucket") {
		t.Errorf("Delete in a missing bucket = %v, want the NoSuchBucket error", err)
	}
}

// TestGetWithMeta：一个 GET 返回 body，并从响应头里取出对象的用户元数据，键
// 就是签名时用的那些键——不管响应头名称到达时是什么大小写，也不带任何 OSS
// 自己的东西。没有元数据的对象就没有元数据，而 Get 是不带元数据的同一次读取。
func TestGetWithMeta(t *testing.T) {
	c := fakeOSS(t)
	ctx := context.Background()
	b := c.Bucket("bkt")

	data, meta, err := b.(storage.MetaGetter).GetWithMeta(ctx, "users/delta.dat")
	if err != nil || string(data) != `{"a":1}` {
		t.Fatalf("GetWithMeta = %q, %v", data, err)
	}
	if len(meta) != 2 || meta["path"] != "/profile" || meta["merge-type"] != "2" {
		t.Fatalf("metadata = %v; want path and merge-type and nothing else", meta)
	}
	if data, err := b.Get(ctx, "users/delta.dat"); err != nil || string(data) != `{"a":1}` {
		t.Fatalf("Get = %q, %v", data, err)
	}

	data, meta, err = b.(storage.MetaGetter).GetWithMeta(ctx, "users/1700000000_1.snap")
	if err != nil || string(data) != `{"doc":true}` || len(meta) != 0 {
		t.Fatalf("an object without metadata = %q, %v, %v", data, meta, err)
	}
	if _, _, err := b.(storage.MetaGetter).GetWithMeta(ctx, "users/missing.dat"); err == nil || !strings.Contains(err.Error(), "NoSuchKey") {
		t.Fatalf("a missing object = %v, want the NoSuchKey error", err)
	}
}

// TestRealBucket_AnUploadKeepsItsMetadata 验证的是任何假服务器都证明不了的
// 那一件事：OSS 自己会保存预签名上传签名时带的内容，并把它连同 body 一起
// 交回。只有指向一个真实的 bucket 时它才运行：
//
//	LAKE_TEST_OSS_REGION=cn-hangzhou LAKE_TEST_OSS_BUCKET=my-bucket \
//	LAKE_TEST_OSS_ACCESS_KEY=... LAKE_TEST_OSS_SECRET_KEY=... \
//	go test ./storage/oss -run RealBucket -v
//
// 它在 lake-selftest/ 下写入一个对象，然后再把它删掉。这组凭证要能写入、读取
// 和删除对象。
func TestRealBucket_AnUploadKeepsItsMetadata(t *testing.T) {
	cfg := Config{
		Region:    os.Getenv("LAKE_TEST_OSS_REGION"),
		AccessKey: os.Getenv("LAKE_TEST_OSS_ACCESS_KEY"),
		SecretKey: os.Getenv("LAKE_TEST_OSS_SECRET_KEY"),
	}
	bucketName := os.Getenv("LAKE_TEST_OSS_BUCKET")
	if cfg.Region == "" || cfg.AccessKey == "" || cfg.SecretKey == "" || bucketName == "" {
		t.Skip("set LAKE_TEST_OSS_REGION, LAKE_TEST_OSS_BUCKET, LAKE_TEST_OSS_ACCESS_KEY and LAKE_TEST_OSS_SECRET_KEY to run against a real bucket")
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	b := c.Bucket(bucketName)
	path := fmt.Sprintf("lake-selftest/%032x.dat", time.Now().UnixNano())
	t.Cleanup(func() { _ = b.(storage.Deleter).Delete(ctx, path) })

	up, err := b.(storage.Presigner).PresignPut(ctx, path, storage.PresignOptions{
		TTL:          time.Minute,
		UserMetadata: map[string]string{"path": "/profile/name_$1", "merge-type": "2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	put := func(headers map[string]string) int {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, up.Method, up.URL, strings.NewReader(`{"a":1}`))
		if err != nil {
			t.Fatal(err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}

	// 元数据是签名的一部分：漏掉它或改动它的上传都会被拒绝，所以不可能存在
	// 不带这些元数据的对象。
	without := map[string]string{"x-oss-forbid-overwrite": "true"}
	if status := put(without); status != http.StatusForbidden {
		t.Errorf("an upload without the signed metadata got %d, want 403", status)
	}
	changed := map[string]string{}
	for k, v := range up.Headers {
		changed[k] = v
	}
	changed["x-oss-meta-path"] = "/"
	if status := put(changed); status != http.StatusForbidden {
		t.Errorf("an upload with a changed path got %d, want 403", status)
	}

	if status := put(up.Headers); status != http.StatusOK {
		t.Fatalf("the upload got %d, want 200", status)
	}
	if status := put(up.Headers); status != http.StatusConflict {
		t.Errorf("a second upload got %d, want 409: an object is created once", status)
	}

	data, meta, err := b.(storage.MetaGetter).GetWithMeta(ctx, path)
	if err != nil || string(data) != `{"a":1}` {
		t.Fatalf("GetWithMeta = %q, %v", data, err)
	}
	if len(meta) != 2 || meta["path"] != "/profile/name_$1" || meta["merge-type"] != "2" {
		t.Fatalf("metadata = %v; want exactly what the upload was signed with", meta)
	}

	d := b.(storage.Deleter)
	if err := d.Delete(ctx, path); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := d.Delete(ctx, path); err != nil {
		t.Fatalf("Delete of the object that is gone: %v", err)
	}
}

// TestNew_InsideFunctionCompute：Lake 自己的请求走哪个网络不是一项设置。
// FC_REGION 给出函数运行所在的地域；同一地域的 Client 把请求发往该地域的内网
// 主机，其他任何地域的 Client——包括 ID 只是以它开头的地域，这里用的是一个
// 虚构的地域——则发往公网主机。上传 URL 是给客户端用的，而客户端可能在任何
// 地方，所以不管哪种情况它写的都是公网主机。
func TestNew_InsideFunctionCompute(t *testing.T) {
	ctx := context.Background()
	requestsOf := func(region string) (own []string, upload string) {
		t.Helper()
		c, err := New(Config{Region: region, AccessKey: "ak", SecretKey: "sk"})
		if err != nil {
			t.Fatal(err)
		}
		c.http = &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			own = append(own, r.URL.Scheme+"://"+r.URL.Host)
			status := http.StatusOK
			if r.Method == http.MethodDelete {
				status = http.StatusNoContent // OSS 对删除的应答就是这个
			}
			return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
		})}
		b := c.Bucket("bkt")
		if _, err := b.Get(ctx, "users/x.dat"); err != nil {
			t.Fatal(err)
		}
		if err := b.Put(ctx, "users/x.snap", []byte(`{}`)); err != nil {
			t.Fatal(err)
		}
		if err := b.(storage.Deleter).Delete(ctx, "users/x.dat"); err != nil {
			t.Fatal(err)
		}
		up, err := b.(storage.Presigner).PresignPut(ctx, "users/x.dat", storage.PresignOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return own, up.URL
	}
	check := func(where, region, ownHost string) {
		t.Helper()
		own, upload := requestsOf(region)
		for _, got := range own {
			if got != "https://bkt."+ownHost {
				t.Errorf("%s, region %s: a request of Lake's own went to %s, want %s", where, region, got, ownHost)
			}
		}
		if len(own) != 3 {
			t.Errorf("%s, region %s: %d requests, want 3", where, region, len(own))
		}
		if want := "https://bkt.oss-" + region + ".aliyuncs.com/users/x.dat?"; !strings.HasPrefix(upload, want) {
			t.Errorf("%s, region %s: upload URL %s, want it to begin with %s", where, region, upload, want)
		}
	}

	t.Setenv("FC_REGION", "") // 不管运行测试的机器上它是什么值
	check("outside Function Compute", "cn-shanghai", "oss-cn-shanghai.aliyuncs.com")

	t.Setenv("FC_REGION", "cn-shanghai")
	check("in a function of cn-shanghai", "cn-shanghai", "oss-cn-shanghai-internal.aliyuncs.com")
	check("in a function of cn-shanghai", "cn-shanghai-2", "oss-cn-shanghai-2.aliyuncs.com")
	check("in a function of cn-shanghai", "cn-hangzhou", "oss-cn-hangzhou.aliyuncs.com")
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestType：Redis 里为一个 OSS provider 保存的设置是一个 JSON 形式的 Config。
// Type 把它们打开成一个客户端，这个客户端的 bucket 针对设置里指明的地域做
// 预签名；缺少地域或密钥的设置，或者其中写的不是地域 ID 的设置，都会被拒绝，
// 而且没有任何错误会把密钥复述出来。
func TestType(t *testing.T) {
	const secret = "TOP-SECRET-KEY"
	if Type.Name != "oss" {
		t.Fatalf("Type.Name = %q", Type.Name)
	}
	bucket, err := Type.Open([]byte(`{"type":"oss","region":"cn-hangzhou","accessKey":"ak","secretKey":"` + secret + `"}`))
	if err != nil {
		t.Fatal(err)
	}
	up, err := bucket("bkt").(storage.Presigner).PresignPut(context.Background(), "users/x.dat", storage.PresignOptions{})
	if err != nil || !strings.Contains(up.URL, "//bkt.oss-cn-hangzhou.aliyuncs.com/") {
		t.Fatalf("presigned URL = %s, %v", up.URL, err)
	}
	if _, ok := bucket("bkt").(storage.MetaGetter); !ok {
		t.Fatal("a bucket opened from settings cannot hold deltas")
	}
	for name, settings := range map[string]string{
		"no region":           `{"type":"oss","accessKey":"ak","secretKey":"` + secret + `"}`,
		"an endpoint instead": `{"type":"oss","endpoint":"oss-cn-hangzhou","accessKey":"ak","secretKey":"` + secret + `"}`,
		"not a region id":     `{"type":"oss","region":"oss-cn-hangzhou","accessKey":"ak","secretKey":"` + secret + `"}`,
		"no accessKey":        `{"type":"oss","region":"cn-hangzhou","secretKey":"` + secret + `"}`,
		"no secretKey":        `{"type":"oss","region":"cn-hangzhou","accessKey":"ak"}`,
		"not JSON":            `{"type":"oss","secretKey":"` + secret,
		"wrong shape":         `{"type":"oss","region":7,"secretKey":"` + secret + `"}`,
	} {
		if _, err := Type.Open([]byte(settings)); err == nil || strings.Contains(err.Error(), secret) {
			t.Errorf("%s: Open = %v; want an error that does not repeat the key", name, err)
		}
	}
}

// TestNew_ConnectionsAreKeptForTheNextRead：一次读取会同时取一个快照和最多
// 十个 delta，全都来自同一个 bucket，也就是同一个主机。Go 的默认 transport
// 对每个主机保留两个空闲连接，所以每次读取都要新开九个连接——每个都要做一次
// TCP 握手和一次 TLS 握手——然后再把它们关掉。这个客户端自己的 transport 会
// 保留这些连接：第二批同样数量的请求不会新开任何连接。
func TestNew_ConnectionsAreKeptForTheNextRead(t *testing.T) {
	const burst = 11
	var opened atomic.Int32
	arrived, release := make(chan struct{}, burst), make(chan struct{})
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-release // 把一批请求里的每一个都按住，直到它们全部到齐
		fmt.Fprint(w, `{}`)
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	server, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}

	c, err := New(Config{Region: "cn-test", AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	// 客户端自己的 transport，只是在途中把地址改掉。
	c.http.Transport = toFake{server: server, through: c.http.Transport}
	b := c.Bucket("bkt")

	read := func() {
		t.Helper()
		var wg sync.WaitGroup
		for i := 0; i < burst; i++ {
			wg.Go(func() {
				if _, err := b.Get(context.Background(), fmt.Sprintf("users/%d.dat", i)); err != nil {
					t.Error(err)
				}
			})
		}
		for i := 0; i < burst; i++ {
			<-arrived
		}
		for i := 0; i < burst; i++ {
			release <- struct{}{}
		}
		wg.Wait()
	}
	read()
	first := opened.Load()
	read()
	if second := opened.Load() - first; first != burst || second != 0 {
		t.Fatalf("connections opened: %d by the first read, %d by the second; want %d and 0", first, second, burst)
	}
}

// TestError_AnAnswerThatIsNotFromOSS：途中的代理或网关给出的应答里没有 OSS
// 的 XML。这时错误会用文字说出状态，而不是一行空字段。
func TestError_AnAnswerThatIsNotFromOSS(t *testing.T) {
	c, err := New(Config{Region: "cn-test", AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	c.http = &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusBadGateway, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("<html>bad gateway</html>"))}, nil
	})}
	_, err = c.Bucket("bkt").Get(context.Background(), "users/x.dat")
	var refused *Error
	if !errors.As(err, &refused) || refused.Status != http.StatusBadGateway || refused.Code != "" {
		t.Fatalf("Get = %v", err)
	}
	if !strings.Contains(err.Error(), "502 Bad Gateway") || strings.Contains(err.Error(), "request )") {
		t.Fatalf("the error does not say what happened: %v", err)
	}
}

// TestDo_ARequestIsDoneAtOneStatus：对整个对象的 GET 以及对 PUT，OSS 应答
// 200；对 DELETE 应答 204。其他任何应答都不表示请求已经完成，206 尤其不是：
// 它带的是对象的一部分，读取会把它当作整个对象来合并——并保存为 catalog 的
// 快照。
func TestDo_ARequestIsDoneAtOneStatus(t *testing.T) {
	c, err := New(Config{Region: "cn-test", AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	var status int
	c.http.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("1")), Request: r}, nil
	})
	ctx, b := context.Background(), c.Bucket("bkt")
	for _, request := range []struct {
		method string
		done   int
		send   func() error
	}{
		{"GET", http.StatusOK, func() error { _, err := b.Get(ctx, "orders/1_1.snap"); return err }},
		{"PUT", http.StatusOK, func() error { return b.Put(ctx, "orders/1_1.snap", []byte("123")) }},
		{"DELETE", http.StatusNoContent, func() error { return b.(storage.Deleter).Delete(ctx, "orders/1_1.snap") }},
	} {
		for _, status = range []int{200, 201, 202, 203, 204, 206} {
			err := request.send()
			if status == request.done && err != nil {
				t.Errorf("%s answered %d: %v, want it done", request.method, status, err)
			}
			if status != request.done && (err == nil || !strings.Contains(err.Error(), http.StatusText(status))) {
				t.Errorf("%s answered %d: %v, want an error that says %q", request.method, status, err, http.StatusText(status))
			}
		}
	}
}

// TestNew_ARedirectIsNotFollowed：一个签名 URL 只对应一个地址。被转往别处的
// PUT 或 DELETE，Go 会在那里改用 GET 重发，而那个 GET 的 200 会被当成上传或
// 删除的应答——于是记录下一个从未存进去的快照，或者修剪掉一个对象还在的
// 条目。重定向本身就是应答，而它不算成功。
func TestNew_ARedirectIsNotFollowed(t *testing.T) {
	c, err := New(Config{Region: "cn-test", AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	var seen []string
	c.http.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		seen = append(seen, r.Method+" "+r.URL.Path)
		if r.URL.Path == "/landing" {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("welcome")), Request: r}, nil
		}
		return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {"https://elsewhere.example/landing"}}, Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
	})
	ctx, b := context.Background(), c.Bucket("bkt")
	if err := b.Put(ctx, "orders/1_1.snap", []byte(`{}`)); err == nil || !strings.Contains(err.Error(), "302") {
		t.Errorf("Put through a redirect = %v, want an error that says 302", err)
	}
	if err := b.(storage.Deleter).Delete(ctx, "orders/1_1.snap"); err == nil {
		t.Error("Delete through a redirect reported success")
	}
	if _, err := b.Get(ctx, "orders/1_1.snap"); err == nil {
		t.Error("Get through a redirect returned what was at the other address")
	}
	if want := []string{"PUT /orders/1_1.snap", "DELETE /orders/1_1.snap", "GET /orders/1_1.snap"}; !slices.Equal(seen, want) {
		t.Errorf("requests sent: %v, want %v", seen, want)
	}
}

// TestNew_AProgramsOwnDefaultTransportIsKept：如果程序在
// http.DefaultTransport 里放了自己的 transport——代理、追踪——Lake 的请求
// 就会经过它，和这个程序的其他所有请求一样。
func TestNew_AProgramsOwnDefaultTransportIsKept(t *testing.T) {
	was := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = was })
	var through int
	http.DefaultTransport = roundTrip(func(r *http.Request) (*http.Response, error) {
		through++
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{}`)), Request: r}, nil
	})
	c, err := New(Config{Region: "cn-test", AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Bucket("bkt").Get(context.Background(), "users/x.dat"); err != nil || through != 1 {
		t.Fatalf("Get = %v, with %d requests through the program's transport; want 1", err, through)
	}
}

// TestPresignPut_OnlyWhatCanBeAHeaderIsSigned：被签名的内容会作为请求头
// 发送。带换行的值会被签成第二个请求头——这里是从另一个 bucket 复制——于是
// 拿到 URL 的人就能带着 Lake 的签名发送它。这样的值会被拒绝，不合格的元数据
// 名称也同样会被拒绝。
func TestPresignPut_OnlyWhatCanBeAHeaderIsSigned(t *testing.T) {
	c, err := New(Config{Region: "cn-hangzhou", AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	p, ctx := c.Bucket("bkt").(storage.Presigner), context.Background()
	for name, opts := range map[string]storage.PresignOptions{
		"a content type that brings a header":   {ContentType: "application/json\nx-oss-copy-source:/private/secret.json"},
		"a content type with a carriage return": {ContentType: "application/json\r\nx-oss-object-acl:public-read"},
		"a metadata value that brings a header": {UserMetadata: map[string]string{"path": "/a\nx-oss-copy-source:/private/secret.json"}},
		"a metadata name with a colon":          {UserMetadata: map[string]string{"a:b": "v"}},
		"a metadata name with a line break":     {UserMetadata: map[string]string{"a\nx-oss-object-acl": "public-read"}},
		"a metadata name with a space":          {UserMetadata: map[string]string{"a b": "v"}},
		"an empty metadata name":                {UserMetadata: map[string]string{"": "v"}},
	} {
		if up, err := p.PresignPut(ctx, "users/x.dat", opts); err == nil {
			t.Errorf("%s was signed: %v", name, up.Headers)
		}
	}
	up, err := p.PresignPut(ctx, "users/x.dat", storage.PresignOptions{
		ContentType:  "application/json; charset=utf-8",
		UserMetadata: map[string]string{"Path": "/profile/name_$1.v2-a", "merge-type": "2"},
	})
	if err != nil || up.Headers["x-oss-meta-path"] != "/profile/name_$1.v2-a" || up.Headers["x-oss-meta-merge-type"] != "2" || up.Headers["Content-Type"] != "application/json; charset=utf-8" {
		t.Fatalf("an ordinary upload: %v, %v", up.Headers, err)
	}
}
