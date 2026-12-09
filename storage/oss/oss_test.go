package oss

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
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

// fakeOSS answers the two requests a cleanup makes, the way OSS does: a
// DELETE of an object, and a ListObjectsV2 of a folder in two pages.
func fakeOSS(t *testing.T) (*Client, *[]string) {
	t.Helper()
	var seen []string
	fail := func(w http.ResponseWriter, status int, code string) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(status)
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message><RequestId>1</RequestId><HostId>h</HostId></Error>`, code, code)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Method+" "+r.URL.Path+"?"+r.URL.RawQuery)
		switch {
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/nobucket/"):
			fail(w, http.StatusNotFound, "NoSuchBucket")
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/denied.dat"):
			fail(w, http.StatusForbidden, "AccessDenied")
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/nosuchkey.dat"):
			fail(w, http.StatusNotFound, "NoSuchKey")
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent) // what OSS answers, present or not
		case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
			q := r.URL.Query()
			if q.Get("prefix") != "users/" || q.Get("delimiter") != "/" {
				fail(w, http.StatusBadRequest, "InvalidArgument")
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			if q.Get("continuation-token") == "" {
				fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Prefix>users/</Prefix><Delimiter>/</Delimiter><IsTruncated>true</IsTruncated><NextContinuationToken>page2</NextContinuationToken>
<Contents><Key>users/</Key><LastModified>2026-01-02T03:04:05.000Z</LastModified><Size>0</Size></Contents>
<Contents><Key>users/1700000000_5.snap</Key><LastModified>2026-01-02T03:04:05.000Z</LastModified><Size>120</Size></Contents>
<CommonPrefixes><Prefix>users/orders/</Prefix></CommonPrefixes></ListBucketResult>`)
				return
			}
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Prefix>users/</Prefix><Delimiter>/</Delimiter><IsTruncated>false</IsTruncated>
<Contents><Key>users/1700000100_1-g1.snap</Key><LastModified>2026-01-03T00:00:00.000Z</LastModified><Size>340</Size></Contents></ListBucketResult>`)
		default:
			fail(w, http.StatusBadRequest, "Unexpected")
		}
	}))
	t.Cleanup(srv.Close)
	c, err := New(Config{Endpoint: srv.URL, AccessKey: "ak", SecretKey: "sk"})
	if err != nil {
		t.Fatal(err)
	}
	return c, &seen
}

// TestDelete_OnlyAMissingObjectIsNotAFailure: a delete succeeds when OSS
// deleted the object or says the object is not there. Every other answer is
// an error — above all a missing bucket, which looks similar and means the
// opposite: the request never reached the place the object would be in.
func TestDelete_OnlyAMissingObjectIsNotAFailure(t *testing.T) {
	c, _ := fakeOSS(t)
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

// TestList_TheFilesOfOneFolder: List asks for the folder with the "/"
// delimiter, follows the continuation token to the end, and returns the
// objects directly inside it — not the folder marker, not the folder below.
func TestList_TheFilesOfOneFolder(t *testing.T) {
	c, seen := fakeOSS(t)
	got, err := c.Bucket("bkt").(storage.Lister).List(context.Background(), "users")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Path != "users/1700000000_5.snap" || got[0].Size != 120 ||
		got[1].Path != "users/1700000100_1-g1.snap" || got[1].Size != 340 ||
		!got[0].ModTime.Equal(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)) {
		t.Fatalf("List = %+v", got)
	}
	if len(*seen) != 2 || !strings.Contains((*seen)[1], "continuation-token=page2") {
		t.Fatalf("requests = %v, want two pages, the second with the token", *seen)
	}
}
