package oss

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/hkloudou/lake/v3/storage"
)

// TestPresignPut_ForbidsOverwrite: the signed URL must pin
// x-oss-forbid-overwrite so a presigned PUT can create its object only once,
// and the header must be handed to the client (it is part of the signature).
// SignURL is pure local computation, so this needs no network.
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
	if up.Headers["x-oss-meta-path"] != "/profile" || up.Method != "PUT" || !strings.Contains(up.URL, "Signature=") {
		t.Fatalf("unexpected presign result: %+v", up)
	}
}

// fakeOSS answers the way OSS does: a DELETE of an object, and a GET, whose
// response carries the object's user metadata as x-oss-meta-* headers next
// to headers of OSS's own.
func fakeOSS(t *testing.T) *Client {
	t.Helper()
	fail := func(w http.ResponseWriter, status int, code string) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(status)
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message><RequestId>1</RequestId><HostId>h</HostId></Error>`, code, code)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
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
	c, err := New(Config{Endpoint: srv.URL, AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	return c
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
