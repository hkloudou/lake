package oss

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/storage"
)

// TestPresignPut_ForbidsOverwrite: the signed URL must pin
// x-oss-forbid-overwrite so a presigned PUT can create its object only once,
// and the header must be handed to the client (it is part of the signature).
// Signing is pure local computation, so this needs no network.
func TestPresignPut_ForbidsOverwrite(t *testing.T) {
	c, err := New(Config{Endpoint: "oss-cn-hangzhou", AccessKey: "ak", SecretKey: "sk"})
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

// fakeOSS answers the way OSS does. It checks the signature of every request
// first — computed from the request as it arrived, so a request that does
// not carry what was signed is refused, as OSS refuses it. Then: a PUT is
// kept, a DELETE of an object is answered, and a GET returns what was put,
// or an object whose user metadata comes as x-oss-meta-* headers next to
// headers of OSS's own.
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
		q := r.URL.Query()
		bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		headers := map[string]string{}
		for name, values := range r.Header {
			headers[name] = values[0]
		}
		at, _ := time.Parse("20060102T150405Z", q.Get("x-oss-date"))
		ttl, _ := time.ParseDuration(q.Get("x-oss-expires") + "s")
		if want := sign(r.Method, bucket, key, "cn-test", "ak", "sk", headers, ttl, at); q.Get("x-oss-signature") != want.Get("x-oss-signature") {
			fail(w, http.StatusForbidden, "SignatureDoesNotMatch")
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodPut && r.Header.Get("x-oss-forbid-overwrite") == "true" && put[r.URL.Path] != nil:
			fail(w, http.StatusConflict, "FileAlreadyExists")
		case r.Method == http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			kept := http.Header{"Body": {string(body)}}
			for name, values := range r.Header {
				if strings.HasPrefix(strings.ToLower(name), "x-oss-meta-") {
					kept[name] = values
				}
			}
			put[r.URL.Path] = kept
		case r.Method == http.MethodGet && put[r.URL.Path] != nil:
			for name, values := range put[r.URL.Path] {
				if name != "Body" {
					w.Header()[name] = values
				}
			}
			fmt.Fprint(w, put[r.URL.Path].Get("Body"))
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/nobucket/"):
			fail(w, http.StatusNotFound, "NoSuchBucket")
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/denied.dat"):
			fail(w, http.StatusForbidden, "AccessDenied")
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/nosuchkey.dat"):
			fail(w, http.StatusNotFound, "NoSuchKey")
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent) // what OSS answers, present or not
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
	c, err := New(Config{Endpoint: srv.URL, AccessKey: "ak", SecretKey: "sk", Region: "cn-test"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestRequestsCarryWhatWasSigned goes the whole way against a server that
// checks signatures: Lake's own PUT and GET, and an upload through a
// presigned URL the way a client does it. The upload is accepted with the
// headers it was signed with, keeps its metadata, cannot be repeated, and is
// refused when a header is missing or changed — which is what makes the
// metadata of a delta something a client cannot alter.
func TestRequestsCarryWhatWasSigned(t *testing.T) {
	ctx, b := context.Background(), fakeOSS(t).Bucket("bkt")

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
		resp, err := http.DefaultClient.Do(req)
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

// TestRegion: requests are signed for a region. It is read from an endpoint
// of OSS's own, internal or not, in any of the three ways to write one; an
// endpoint that names none needs it said, and what is said wins.
func TestRegion(t *testing.T) {
	for endpoint, want := range map[string]string{
		"oss-cn-hangzhou":                                  "cn-hangzhou",
		"oss-cn-hangzhou-internal":                         "cn-hangzhou",
		"oss-cn-shanghai-finance-1.aliyuncs.com":           "cn-shanghai-finance-1",
		"https://oss-ap-southeast-1-internal.aliyuncs.com": "ap-southeast-1",
	} {
		c, err := New(Config{Endpoint: endpoint, AccessKey: "ak", SecretKey: "sk"})
		if err != nil || c.region != want {
			t.Errorf("endpoint %q: region %q, %v; want %q", endpoint, c.region, err, want)
		}
	}
	for _, endpoint := range []string{"https://files.example.com", "http://127.0.0.1:9000", "oss-accelerate.aliyuncs.com"} {
		if c, err := New(Config{Endpoint: endpoint, AccessKey: "ak", SecretKey: "sk"}); err == nil {
			t.Errorf("endpoint %q: region %q without being told one", endpoint, c.region)
		}
		c, err := New(Config{Endpoint: endpoint, AccessKey: "ak", SecretKey: "sk", Region: "cn-beijing"})
		if err != nil || c.region != "cn-beijing" {
			t.Errorf("endpoint %q with a region said: %q, %v", endpoint, c.region, err)
		}
	}
	// A bucket is in front of a host that is a name, and in the path of one that is an address.
	named, _ := New(Config{Endpoint: "oss-cn-hangzhou", AccessKey: "ak", SecretKey: "sk"})
	local, _ := New(Config{Endpoint: "http://127.0.0.1:9000", AccessKey: "ak", SecretKey: "sk", Region: "cn-test"})
	if u := named.Bucket("bkt").(*bucket).url("GET", "a/b.dat", nil, time.Minute); !strings.HasPrefix(u, "https://bkt.oss-cn-hangzhou.aliyuncs.com/a/b.dat?") {
		t.Errorf("URL = %s", u)
	}
	if u := local.Bucket("bkt").(*bucket).url("GET", "a/b.dat", nil, time.Minute); !strings.HasPrefix(u, "http://127.0.0.1:9000/bkt/a/b.dat?") {
		t.Errorf("URL = %s", u)
	}
}

// TestDelete_OnlyAMissingObjectIsNotAFailure: a delete succeeds when OSS
// deleted the object or says the object is not there. Every other answer is
// an error — above all a missing bucket, which looks similar and means the
// opposite: the request never reached the place the object would be in.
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

// TestGetWithMeta: one GET returns the body and, out of the response
// headers, the object's user metadata under the keys it was signed with —
// whatever case the header names arrive in, and nothing of OSS's own. An
// object without metadata has none, and Get is the same read without it.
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

// TestRealBucket_AnUploadKeepsItsMetadata is the one thing no fake can show:
// that OSS itself stores what a presigned upload was signed with and hands
// it back with the body. It runs only when pointed at a real bucket:
//
//	LAKE_TEST_OSS_ENDPOINT=oss-cn-hangzhou LAKE_TEST_OSS_BUCKET=my-bucket \
//	LAKE_TEST_OSS_ACCESS_KEY=... LAKE_TEST_OSS_SECRET_KEY=... \
//	go test ./storage/oss -run RealBucket -v
//
// It writes one object under lake-selftest/ and deletes it again. The
// credentials need to put, get and delete objects.
func TestRealBucket_AnUploadKeepsItsMetadata(t *testing.T) {
	cfg := Config{
		Endpoint:  os.Getenv("LAKE_TEST_OSS_ENDPOINT"),
		AccessKey: os.Getenv("LAKE_TEST_OSS_ACCESS_KEY"),
		SecretKey: os.Getenv("LAKE_TEST_OSS_SECRET_KEY"),
	}
	bucketName := os.Getenv("LAKE_TEST_OSS_BUCKET")
	if cfg.Endpoint == "" || cfg.AccessKey == "" || cfg.SecretKey == "" || bucketName == "" {
		t.Skip("set LAKE_TEST_OSS_ENDPOINT, LAKE_TEST_OSS_BUCKET, LAKE_TEST_OSS_ACCESS_KEY and LAKE_TEST_OSS_SECRET_KEY to run against a real bucket")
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

	// The metadata is part of the signature: an upload that leaves it out,
	// or changes it, is refused, so no object can exist without it.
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

// TestEndpoint_InsideFunctionCompute: FC_REGION names the region a function
// runs in, and a shorthand endpoint of that same region is reached over the
// internal network without being told to. A region whose name merely begins
// with it is another region, and stays on the public endpoint.
func TestEndpoint_InsideFunctionCompute(t *testing.T) {
	t.Setenv("FC_REGION", "cn-shanghai")
	host := func(endpoint string) string {
		t.Helper()
		c, err := New(Config{Endpoint: endpoint, AccessKey: "ak", SecretKey: "sk"})
		if err != nil {
			t.Fatal(err)
		}
		up, err := c.Bucket("bkt").(storage.Presigner).PresignPut(context.Background(), "users/x.dat", storage.PresignOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return up.URL
	}
	for endpoint, want := range map[string]string{
		"oss-cn-shanghai":           "bkt.oss-cn-shanghai-internal.aliyuncs.com",
		"oss-cn-shanghai-finance-1": "bkt.oss-cn-shanghai-finance-1.aliyuncs.com",
		"oss-cn-hangzhou":           "bkt.oss-cn-hangzhou.aliyuncs.com",
		"oss-cn-shanghai-internal":  "bkt.oss-cn-shanghai-internal.aliyuncs.com",
	} {
		if got := host(endpoint); !strings.Contains(got, "//"+want+"/") {
			t.Errorf("endpoint %q: upload URL %s, want the host %s", endpoint, got, want)
		}
	}
}

// TestType: the settings kept in Redis for an OSS provider are a Config as
// JSON. Type opens them into a client whose buckets presign against the
// endpoint they name; settings without an endpoint or a key are refused, and
// no error repeats a key.
func TestType(t *testing.T) {
	const secret = "TOP-SECRET-KEY"
	if Type.Name != "oss" {
		t.Fatalf("Type.Name = %q", Type.Name)
	}
	bucket, err := Type.Open([]byte(`{"type":"oss","endpoint":"oss-cn-hangzhou","accessKey":"ak","secretKey":"` + secret + `"}`))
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
	internal, err := Type.Open([]byte(`{"type":"oss","endpoint":"oss-cn-hangzhou","accessKey":"ak","secretKey":"sk","internal":true}`))
	if err != nil {
		t.Fatal(err)
	}
	if up, _ := internal("bkt").(storage.Presigner).PresignPut(context.Background(), "x.dat", storage.PresignOptions{}); !strings.Contains(up.URL, "oss-cn-hangzhou-internal.aliyuncs.com") {
		t.Fatalf("internal: presigned URL = %s", up.URL)
	}

	for name, settings := range map[string]string{
		"no endpoint":  `{"type":"oss","accessKey":"ak","secretKey":"` + secret + `"}`,
		"no accessKey": `{"type":"oss","endpoint":"oss-cn-hangzhou","secretKey":"` + secret + `"}`,
		"no secretKey": `{"type":"oss","endpoint":"oss-cn-hangzhou","accessKey":"ak"}`,
		"not JSON":     `{"type":"oss","secretKey":"` + secret,
		"wrong shape":  `{"type":"oss","endpoint":7,"secretKey":"` + secret + `"}`,
	} {
		if _, err := Type.Open([]byte(settings)); err == nil || strings.Contains(err.Error(), secret) {
			t.Errorf("%s: Open = %v; want an error that does not repeat the key", name, err)
		}
	}
}
