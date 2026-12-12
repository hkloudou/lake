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

// sign 返回一个预签名请求的查询参数：OSS 的签名版本 4，放在 URL 里携带。本包
// 发出的每个请求都是这种请求——交给客户端的上传，以及 Lake 自己做的读取、
// 写入和删除——所以签名的方式只有一种，一个请求只需要一个 URL。
//
// headers 是请求将要携带的请求头。其中 Content-Type、Content-MD5 和每个
// x-oss-* 请求头都是签名的一部分：请求必须原样发送它们，否则 OSS 会拒绝它。
//
// body 不被签名（UNSIGNED-PAYLOAD），每个预签名请求都是如此。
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

	// 被签名的请求头按名称的顺序排列。如果改为对 "name:value" 这样的行排序，
	// "x-oss-meta-a-b" 就会排到 "x-oss-meta-a" 前面，因为 "-" 小于较短名称
	// 结尾处的 ":"。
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
		"\n" + // 没有额外的请求头
		"UNSIGNED-PAYLOAD"
	hashed := sha256.Sum256([]byte(request))
	toSign := "OSS4-HMAC-SHA256\n" + q.Get("x-oss-date") + "\n" + scope + "\n" + hex.EncodeToString(hashed[:])

	// 签名密钥是一步一步派生出来的，最后一步完成签名。
	mac := []byte("aliyun_v4" + secretKey)
	for _, part := range []string{day, region, "oss", "aliyun_v4_request", toSign} {
		h := hmac.New(sha256.New, mac)
		h.Write([]byte(part))
		mac = h.Sum(nil)
	}
	q.Set("x-oss-signature", hex.EncodeToString(mac))
	return q
}

// escape 对除字母、数字和 "-_.~" 之外的所有字符做百分号编码，OSS 在检查签名
// 之前就是这样把请求读回来的。
func escape(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}

// escapePath 是用于对象键的 escape：其中的 "/" 保持不变。
func escapePath(key string) string {
	return strings.ReplaceAll(escape(key), "%2F", "/")
}
