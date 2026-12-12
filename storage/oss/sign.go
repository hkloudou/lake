package oss

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// sign returns the query of a presigned request: OSS's signature version 4,
// carried in the URL. Every request this package makes is one of these —
// the uploads a client is handed and the reads, writes and deletes Lake does
// itself — so there is one way of signing, and a URL is all a request needs.
//
// headers are the ones the request will carry. Of those, Content-Type,
// Content-MD5 and every x-oss-* header are part of the signature: the
// request must send them exactly, or OSS refuses it.
//
// The body is not signed (UNSIGNED-PAYLOAD), as in every presigned request.
func sign(method, bucket, key, region, accessKey, secretKey string, headers map[string]string, ttl time.Duration, now time.Time) url.Values {
	now = now.UTC()
	day := now.Format("20060102")
	scope := day + "/" + region + "/oss/aliyun_v4_request"
	q := url.Values{
		"x-oss-signature-version": {"OSS4-HMAC-SHA256"},
		"x-oss-credential":        {accessKey + "/" + scope},
		"x-oss-date":              {now.Format("20060102T150405Z")},
		"x-oss-expires":           {strconv.FormatInt(int64(ttl/time.Second), 10)},
	}

	// The signed headers go in the order of their names. Sorting the lines
	// "name:value" instead puts "x-oss-meta-a-b" before "x-oss-meta-a", a
	// "-" being less than the ":" that ends the shorter name.
	values := map[string]string{}
	var names []string
	for k, v := range headers {
		if k = strings.ToLower(k); k == "content-type" || k == "content-md5" || strings.HasPrefix(k, "x-oss-") {
			values[k] = strings.TrimSpace(v)
			names = append(names, k)
		}
	}
	sort.Strings(names)
	signed := make([]string, len(names))
	for i, name := range names {
		signed[i] = name + ":" + values[name] + "\n"
	}
	params := make([]string, 0, len(q))
	for k := range q {
		params = append(params, escape(k)+"="+escape(q.Get(k)))
	}
	sort.Strings(params)

	request := method + "\n" +
		"/" + bucket + "/" + escapePath(key) + "\n" +
		strings.Join(params, "&") + "\n" +
		strings.Join(signed, "") + "\n" +
		"\n" + // no additional headers
		"UNSIGNED-PAYLOAD"
	hashed := sha256.Sum256([]byte(request))
	toSign := "OSS4-HMAC-SHA256\n" + q.Get("x-oss-date") + "\n" + scope + "\n" + hex.EncodeToString(hashed[:])

	// The signing key is derived step by step, and the last step signs.
	mac := []byte("aliyun_v4" + secretKey)
	for _, part := range []string{day, region, "oss", "aliyun_v4_request", toSign} {
		h := hmac.New(sha256.New, mac)
		h.Write([]byte(part))
		mac = h.Sum(nil)
	}
	q.Set("x-oss-signature", hex.EncodeToString(mac))
	return q
}

// escape percent-encodes everything but letters, digits and "-_.~", which is
// how OSS reads a request back before it checks the signature.
func escape(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}

// escapePath is escape for an object key: its "/" stay.
func escapePath(key string) string {
	return strings.ReplaceAll(escape(key), "%2F", "/")
}
