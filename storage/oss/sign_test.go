package oss

import (
	"fmt"
	"testing"
	"time"
)

// TestSignMatchesTheOfficialSDK：这些签名是阿里云自己的 Go SDK
// （aliyun-oss-go-sdk v3.0.2，签名版本 4）针对同一时刻的同一个请求算出来的，
// 本包以前封装的就是这个 SDK。sign 必须算出完全相同的结果：签名要么正确，
// 要么 OSS 拒绝请求，而到底是哪一种，只有 OSS 自己的算法说了算。
//
// 这些用例合起来覆盖了 Lake 用到的每种方法、一个不带请求头的请求和一个带有
// 每种被签名请求头的请求——一个 x-oss-* 选项、用户元数据、一个
// Content-Type——以及一个带分片前缀和 "." 段的键，和一个带 "/"、"_"、"$"
// 的值。
func TestSignMatchesTheOfficialSDK(t *testing.T) {
	at, err := time.Parse("20060102T150405Z", "20261211T150706Z")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, key string
		headers     map[string]string
		want        string
	}{
		{"GET", "acme/c42/orders/1700000000_5.snap", nil,
			"521f28135be64ed017463b5d511f74f45e6805582f076fd3132caeb5560c745b"},
		{"DELETE", "acme/c42/orders/0123456789abcdef0123456789abcdef.dat", nil,
			"b518123534ee369db652aed11c555deae81d8d03fba32d362893e0938ce2a657"},
		{"PUT", "acme/c42/orders/1700000000_5.snap", nil,
			"a5af182c86a16dbd6f8694212aa3cb73a37ada2b71b4ba75f820a7de11a3319e"},
		{"PUT", "e853~/acme/.common/c42/orders/0123456789abcdef0123456789abcdef.dat",
			map[string]string{
				"x-oss-forbid-overwrite": "true",
				"x-oss-meta-path":        "/profile/name_$1",
				"x-oss-meta-merge-type":  "2",
				"Content-Type":           "application/json",
			},
			"2fab9aef097e2ddd8001cd7d5e9bfb6edf0d5ee66bd3c24527511cf93d0b550b"},
	} {
		q := sign(tc.method, "bkt", tc.key, "cn-hangzhou", "ak-example", "sk-example-secret", tc.headers, 900*time.Second, at)
		if got := q.Get("x-oss-signature"); got != tc.want {
			t.Errorf("%s %s: signature %s, want the SDK's %s", tc.method, tc.key, got, tc.want)
		}
		if q.Get("x-oss-credential") != "ak-example/20261211/cn-hangzhou/oss/aliyun_v4_request" || q.Get("x-oss-expires") != "900" ||
			q.Get("x-oss-date") != "20261211T150706Z" || q.Get("x-oss-signature-version") != "OSS4-HMAC-SHA256" || len(q) != 5 {
			t.Errorf("%s %s: query %v", tc.method, tc.key, q)
		}
	}
}

// TestSignIsOfTheWholeRequest：被签名的内容只要改动任何一处，签名就会变；
// 没有被签名的请求头，以及被签名的请求头的大小写和顺序，都无关紧要。
func TestSignIsOfTheWholeRequest(t *testing.T) {
	at := time.Unix(1796990000, 0)
	headers := map[string]string{"x-oss-meta-path": "/a", "Content-Type": "application/json"}
	base := func() string {
		return sign("PUT", "bkt", "users/x.dat", "cn-hangzhou", "ak", "sk", headers, time.Minute, at).Get("x-oss-signature")
	}()
	for name, other := range map[string]string{
		"method":        sign("GET", "bkt", "users/x.dat", "cn-hangzhou", "ak", "sk", headers, time.Minute, at).Get("x-oss-signature"),
		"bucket":        sign("PUT", "other", "users/x.dat", "cn-hangzhou", "ak", "sk", headers, time.Minute, at).Get("x-oss-signature"),
		"key":           sign("PUT", "bkt", "users/y.dat", "cn-hangzhou", "ak", "sk", headers, time.Minute, at).Get("x-oss-signature"),
		"region":        sign("PUT", "bkt", "users/x.dat", "cn-shanghai", "ak", "sk", headers, time.Minute, at).Get("x-oss-signature"),
		"key id":        sign("PUT", "bkt", "users/x.dat", "cn-hangzhou", "ak2", "sk", headers, time.Minute, at).Get("x-oss-signature"),
		"secret":        sign("PUT", "bkt", "users/x.dat", "cn-hangzhou", "ak", "sk2", headers, time.Minute, at).Get("x-oss-signature"),
		"expiry":        sign("PUT", "bkt", "users/x.dat", "cn-hangzhou", "ak", "sk", headers, time.Hour, at).Get("x-oss-signature"),
		"moment":        sign("PUT", "bkt", "users/x.dat", "cn-hangzhou", "ak", "sk", headers, time.Minute, at.Add(time.Second)).Get("x-oss-signature"),
		"a value":       sign("PUT", "bkt", "users/x.dat", "cn-hangzhou", "ak", "sk", map[string]string{"x-oss-meta-path": "/", "Content-Type": "application/json"}, time.Minute, at).Get("x-oss-signature"),
		"a header less": sign("PUT", "bkt", "users/x.dat", "cn-hangzhou", "ak", "sk", map[string]string{"Content-Type": "application/json"}, time.Minute, at).Get("x-oss-signature"),
	} {
		if other == base {
			t.Errorf("a different %s gave the same signature", name)
		}
	}
	same := map[string]string{"content-type": "application/json", "X-Oss-Meta-Path": " /a ", "User-Agent": "anything", "Accept-Encoding": "gzip"}
	if got := sign("PUT", "bkt", "users/x.dat", "cn-hangzhou", "ak", "sk", same, time.Minute, at).Get("x-oss-signature"); got != base {
		t.Error("the case of a header name, spaces around a value or a header that is not signed changed the signature")
	}
}

// TestSignOrdersHeadersByName：被签名的请求头按名称的顺序排列。一个名称如果
// 是另一个名称的开头，它就排在前面，尽管当下一个字符小于 ":"（"-" 或数字）
// 时，较长名称的 "name:value" 行会排在它前面。这些签名是官方 SDK
// （aliyun-oss-go-sdk v3.0.2，签名版本 4）针对同一时刻的同一个请求给出的。
func TestSignOrdersHeadersByName(t *testing.T) {
	at, err := time.Parse("20060102T150405Z", "20261212T050334Z")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		names []string
		want  string
	}{
		{[]string{"path", "merge-type"}, "65138fe67bc2aa60d64bd9169e788744c71c420e7bf926de67543456f2598974"},
		{[]string{"type", "user"}, "15ae36d8c1c9628fb7d042b672ee42eb50587611ce467ace3543b9dcf77a153e"},
		{[]string{"a", "a-b"}, "58643e940a5c9bc8b7b4dfc87e504aea81f1e62c11c1de2167426d29fc647019"},
		{[]string{"a", "a1"}, "47d27a12421bbba9b659c2e496a61628bd40d80955232e3818ea7ce8572c6ad8"},
		{[]string{"foo", "foo-bar"}, "026904e1378e7dc457ea0d5bac16fe0fa951bb71448d034911ffa795f48cb6ab"},
		{[]string{"a", "a-b", "a1", "ab", "b"}, "cdf5ca3cb8579661fb0ec2209fbdf525d93ab69cb3d7d0d4510e83bbcb3a6ee9"},
	} {
		headers := map[string]string{"x-oss-forbid-overwrite": "true"}
		for i, name := range tc.names {
			headers["x-oss-meta-"+name] = fmt.Sprintf("v%d", i)
		}
		q := sign("PUT", "bkt", "acme/c42/orders/0123456789abcdef0123456789abcdef.dat", "cn-hangzhou", "ak-example", "sk-example-secret", headers, 900*time.Second, at)
		if got := q.Get("x-oss-signature"); got != tc.want {
			t.Errorf("metadata %v: signature %s, want the SDK's %s", tc.names, got, tc.want)
		}
	}
}
