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
)

// TestPresignPut_ForbidsOverwrite: the signed URL must pin
// x-oss-forbid-overwrite so a presigned PUT can create its object only once,
// and the header must be handed to the client (it is part of the signature).
// Signing is pure local computation, so this needs no network.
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

// toFake sends a request to the fake server whatever host it names, and
// leaves the name in the Host header: that is where OSS, and the fake, read
// the bucket from.
type toFake struct {
	server  *url.URL
	through http.RoundTripper // nil: Go's default transport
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

// fakeOSS is a Client of the region "cn-test" whose requests, and those of
// anyone using its http client, reach a server that answers the way OSS
// does. It checks the signature of every request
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
		bucket, _, _ := strings.Cut(r.Host, ".")
		key, object := strings.TrimPrefix(r.URL.Path, "/"), r.Host+r.URL.Path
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

// TestRequestsCarryWhatWasSigned goes the whole way against a server that
// checks signatures: Lake's own PUT and GET, and an upload through a
// presigned URL the way a client does it. The upload is accepted with the
// headers it was signed with, keeps its metadata, cannot be repeated, and is
// refused when a header is missing or changed — which is what makes the
// metadata of a delta something a client cannot alter.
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

// TestNew_Region: a Client is for one region, named by its id. The id is the
// address — the bucket in front of oss-{region}.aliyuncs.com, over https —
// and what a request is signed for. Anything that is not an id is refused,
// the old way of writing an endpoint above all.
func TestNew_Region(t *testing.T) {
	t.Setenv("FC_REGION", "") // whatever the machine running the test says
	for _, region := range []string{"cn-hangzhou", "ap-southeast-1", "us-west-1", "cn-north-2-gov-1"} {
		c, err := New(Config{Region: region, AccessKey: "ak", SecretKey: "sk"})
		if err != nil {
			t.Errorf("region %q: %v", region, err)
			continue
		}
		b := c.Bucket("bkt").(*bucket)
		if u, want := b.url(c.host, "GET", "a/b.dat", nil, time.Minute), "https://bkt.oss-"+region+".aliyuncs.com/a/b.dat?"; !strings.HasPrefix(u, want) {
			t.Errorf("region %q: URL %s, want it to begin with %s", region, u, want)
		} else if !strings.Contains(u, "%2F"+region+"%2Foss%2Faliyun_v4_request") {
			t.Errorf("region %q: URL %s is not signed for the region", region, u)
		}
	}
	for _, region := range []string{
		"", "oss-cn-hangzhou", "oss-cn-hangzhou-internal", "oss-cn-hangzhou.aliyuncs.com",
		"https://oss-cn-hangzhou.aliyuncs.com", "cn-hangzhou.example.com", "127.0.0.1:9000",
		"CN-Hangzhou", "cn hangzhou", "cn_hangzhou", "cn-hangzhou-", "-cn-hangzhou", "cn--hangzhou", "cn-hangzhou/x",
	} {
		if c, err := New(Config{Region: region, AccessKey: "ak", SecretKey: "sk"}); err == nil {
			t.Errorf("region %q was accepted: host %s", region, c.host)
		}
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
//	LAKE_TEST_OSS_REGION=cn-hangzhou LAKE_TEST_OSS_BUCKET=my-bucket \
//	LAKE_TEST_OSS_ACCESS_KEY=... LAKE_TEST_OSS_SECRET_KEY=... \
//	go test ./storage/oss -run RealBucket -v
//
// It writes one object under lake-selftest/ and deletes it again. The
// credentials need to put, get and delete objects.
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

// TestNew_InsideFunctionCompute: which network Lake's own requests take is
// not a setting. FC_REGION names the region a function runs in; a Client of
// that same region sends its requests to the region's internal host, and one
// of any other region — one whose id merely begins with it included, here a
// made-up one — to the public host. An upload URL is for a client, who is anywhere, so it
// names the public host either way.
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
				status = http.StatusNoContent // what OSS answers a delete with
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

	t.Setenv("FC_REGION", "") // whatever the machine running the test says
	check("outside Function Compute", "cn-shanghai", "oss-cn-shanghai.aliyuncs.com")

	t.Setenv("FC_REGION", "cn-shanghai")
	check("in a function of cn-shanghai", "cn-shanghai", "oss-cn-shanghai-internal.aliyuncs.com")
	check("in a function of cn-shanghai", "cn-shanghai-2", "oss-cn-shanghai-2.aliyuncs.com")
	check("in a function of cn-shanghai", "cn-hangzhou", "oss-cn-hangzhou.aliyuncs.com")
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestType: the settings kept in Redis for an OSS provider are a Config as
// JSON. Type opens them into a client whose buckets presign for the region
// they name; settings without a region or a key, or with what is not a
// region id, are refused, and no error repeats a key.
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

// TestNew_ConnectionsAreKeptForTheNextRead: one read fetches a snapshot and
// up to ten deltas at once, all from one bucket, which is one host. Go's
// default transport keeps two idle connections per host, so each read would
// open nine new ones — a TCP and a TLS handshake each — and close them
// again. The client's own transport keeps them: a second burst of the same
// size opens none.
func TestNew_ConnectionsAreKeptForTheNextRead(t *testing.T) {
	const burst = 11
	var opened atomic.Int32
	arrived, release := make(chan struct{}, burst), make(chan struct{})
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-release // hold every request of a burst until all of them are here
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
	// The client's own transport, with only the address changed on the way.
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

// TestError_AnAnswerThatIsNotFromOSS: a proxy or a gateway on the way answers
// without OSS's XML. The error then says the status in words, not a line of
// empty fields.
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

// TestDo_ARequestIsDoneAtOneStatus: OSS answers the GET of a whole object and
// a PUT with 200, and a DELETE with 204. No other answer means the request
// was done, a 206 least of all: it carries a part of the object, which a read
// would merge — and save as the catalog's snapshot — as if it were all of it.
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

// TestNew_ARedirectIsNotFollowed: a signed URL is for one address. Go would
// repeat a PUT or a DELETE that is sent elsewhere as a GET there, and that
// GET's 200 would pass for the upload or the delete — a snapshot recorded
// that was never stored, an entry trimmed whose object is still there. The
// redirect is the answer, and it is not a success.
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

// TestNew_AProgramsOwnDefaultTransportIsKept: a program that has put a
// transport of its own in http.DefaultTransport — a proxy, tracing — has
// Lake's requests go through it, as every other request of the program does.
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

// TestPresignPut_OnlyWhatCanBeAHeaderIsSigned: what is signed is sent as
// headers. A value with a line break in it would be signed as a second
// header — here a copy from another bucket — which whoever holds the URL
// could then send with Lake's signature on it. It is refused, and so is a
// metadata name that is not one.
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
