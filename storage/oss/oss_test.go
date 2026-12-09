package oss

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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
		storage.PresignOptions{UserMetadata: map[string]string{"catalog": "users"}})
	if err != nil {
		t.Fatal(err)
	}
	if up.Headers["x-oss-forbid-overwrite"] != "true" {
		t.Fatalf("headers = %v, want x-oss-forbid-overwrite=true", up.Headers)
	}
	if up.Headers["x-oss-meta-catalog"] != "users" || up.Method != "PUT" || !strings.Contains(up.URL, "Signature=") {
		t.Fatalf("unexpected presign result: %+v", up)
	}
}

// fakeOSS answers the request a cleanup makes, the way OSS does: a DELETE of
// an object.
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
