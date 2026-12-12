// Package objkey 生成 Lake 规范的对象路径和存储 URI。两者都是 Lake 数据
// 规范的一部分：delta 的 URI（provider://bucket/path）是一个完整、可移植
// 的对象定位符，任何对象存储工具都能用它取到对象。
//
// 路径是原样的 catalog，后面跟一个文件名。catalog 的字符集（ASCII 字母、
// 数字、"_"、"-"，"." 只能在段的最前面，段之间用 "/" 连接）在对象键里
// 不需要转义，而对象存储逐字节比较键，所以什么都不编码。
//
// 一次写入可以要求一个分片：这时它的路径以 ShardPrefix 开头，也就是四位
// 十六进制数字加 "~/"，放在 catalog 前面。
package objkey

import (
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

// ShardPrefix 是放在对象路径前面、用来分散 bucket 负载的前缀：key 的 MD5
// 的前四位十六进制数字，再加 "~/"。对象存储按键的顺序给 bucket 分区，
// 对于负载很重的 bucket，它们的建议就是在键的最前面放一段短哈希。空的 key
// 表示不要分片：前缀是 ""。
//
// 数字后面的 "~" 把分片和 catalog 区分开。"2024" 和 "cafe" 也是 catalog
// 的段，而 "2024/report/x.dat" 不能既是 catalog "2024/report" 的对象，
// 又是 catalog "report" 的对象；catalog 的段里不会有 "~"。
func ShardPrefix(key string) string {
	if key == "" {
		return ""
	}
	sum := md5.Sum([]byte(key))
	return hex.EncodeToString(sum[:2]) + "~/"
}

// ShardOf 返回对象路径开头的分片前缀；没有分片前缀时返回 ""。
func ShardOf(path string) string {
	if len(path) < 6 || path[4:6] != "~/" || !isLowerHex(path[:4]) {
		return ""
	}
	return path[:6]
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// DeltaPath: "{catalog}/{uuid}.dat".
func DeltaPath(catalog, uuid string) string {
	return catalog + "/" + uuid + ".dat"
}

// IsDeltaPath 报告 path 是否是 catalog 的一个 delta 对象：可选的分片前缀，
// 然后是 catalog、"/"、32 位小写十六进制的 UUID 和 ".dat"——也就是
// DeltaPath 生成的路径，前面带不带 ShardPrefix 都可以。WriteNotify 用它把
// 一个不可信 handle 的 URI 绑定到它所指的 catalog 上，不需要另设一个可能
// 与之不一致的 UUID 字段。文件名里没有 "/"，所以嵌套 catalog "a/b" 的
// 对象绝不会被误认为 "a" 的对象。
func IsDeltaPath(catalog, path string) bool {
	path = path[len(ShardOf(path)):]
	pre := catalog + "/"
	if !strings.HasPrefix(path, pre) || !strings.HasSuffix(path, ".dat") {
		return false
	}
	uuid := path[len(pre) : len(path)-len(".dat")]
	return len(uuid) == 32 && isLowerHex(uuid)
}

// SnapPath: "{catalog}/{stopTsSeq}.snap".
func SnapPath(catalog, stopTsSeq string) string {
	return catalog + "/" + stopTsSeq + ".snap"
}

// SnapOrder 读取快照的文件名 "{ts}_{seq}.snap"，把它的截止点作为
// {ts, seq} 返回：这是把一个 catalog 的快照从最旧排到最新的排序键。其他
// 任何名字，ok 都是 false。
func SnapOrder(fileName string) (order [2]uint64, ok bool) {
	name, isSnap := strings.CutSuffix(fileName, ".snap")
	if !isSnap {
		return order, false
	}
	ts, seq, hasSeq := strings.Cut(name, "_")
	if !hasSeq {
		return order, false
	}
	for i, p := range []string{ts, seq} {
		n, err := strconv.ParseUint(p, 10, 64)
		if err != nil || (len(p) > 1 && p[0] == '0') || p[0] == '+' {
			return [2]uint64{}, false
		}
		order[i] = n
	}
	return order, true
}

// BuildURI 拼出 "provider://bucket/path"。
func BuildURI(provider, bucket, path string) string {
	return provider + "://" + bucket + "/" + path
}

// ParseURI 把 "provider://bucket/path" 拆成它的三个部分。
func ParseURI(uri string) (provider, bucket, path string, err error) {
	scheme, rest, ok := strings.Cut(uri, "://")
	if !ok || scheme == "" {
		return "", "", "", fmt.Errorf("invalid storage URI %q (want provider://bucket/path)", uri)
	}
	bkt, key, ok := strings.Cut(rest, "/")
	if !ok || bkt == "" || key == "" {
		return "", "", "", fmt.Errorf("invalid storage URI %q (want provider://bucket/path)", uri)
	}
	return scheme, bkt, key, nil
}
