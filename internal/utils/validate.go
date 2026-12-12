package utils

import (
	"fmt"
	"regexp"
)

// 长度上限，单位是字节。catalog 是它名下每个对象路径的文件夹部分，也是三个
// Redis 键的一部分；字段路径保存在每个 delta 对象的元数据里；provider /
// bucket 嵌在每个 URI 里（真实的对象存储有自己更严的限制，并且会自己报告
// 这些限制）。
const (
	MaxCatalogLen     = 128
	MaxFieldPathLen   = 512
	MaxStoragePartLen = 128
)

var (
	// 字段路径：以 "/" 开头，末尾没有 "/"。段以字母、"_" 或 "$" 开头，后面
	// 可以是字母、数字、"_"、"$"、"." 和 "-"。"/" 是唯一的分隔符：路径就是
	// 它依次经过的键，在 "/" 处拆开，任何键都不需要转义。所以 "/a.b" 是
	// 名为 "a.b" 的成员，"/a/b" 是成员 "a" 的成员 "b"，和 JSON Pointer
	// （RFC 6901）一样，在那里 "." 和其他字符没有区别。
	//
	// 段不以数字开头：路径从不指向数组的元素，而 "/items/0" 读起来却像是
	// 在指向数组的元素。
	fieldPathRegex = regexp.MustCompile(`^/([a-zA-Z_$][a-zA-Z0-9_$.\-]*(/[a-zA-Z_$][a-zA-Z0-9_$.\-]*)*)?$`)
	// Catalog（以及派生值的 indicator）：若干段用单个 "/" 连接。段由 ASCII
	// 字母、数字、"_" 和 "-" 组成，以字母、数字或 "_" 开头；段的最前面可以
	// 带一个 "."（".common"、".system"）。其他位置都没有 "."，所以 "." 和
	// ".." 永远不是段，也没有哪个段带文件扩展名：Lake 放在 catalog 文件夹里
	// 的文件（"{stop}.snap"、"{uuid}.dat"）与它下面各个 catalog 的文件夹
	// 并排，而在文件系统上，同一个路径不能既是文件又是文件夹。这个名字原样
	// 用在 Redis 键和对象路径里，所以字符集选的是在两处都不需要转义的字符
	// （":" 是 Redis 键的分隔符）。
	catalogRegex = regexp.MustCompile(`^\.?[a-zA-Z0-9_][a-zA-Z0-9_\-]*(/\.?[a-zA-Z0-9_][a-zA-Z0-9_\-]*)*$`)
	// Provider / bucket：ParseURI 在第一个 "://" 和第一个 "/" 处拆分，所以
	// 这两部分都不能包含 "/" 或 ":"。
	storagePartRegex = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._\-]*$`)
)

func ValidateFieldPath(path string) error {
	if len(path) > MaxFieldPathLen {
		return fmt.Errorf("invalid field path: %d bytes exceeds the %d-byte limit", len(path), MaxFieldPathLen)
	}
	if !fieldPathRegex.MatchString(path) {
		return fmt.Errorf("invalid field path %q: start with /, no trailing /, segments [a-zA-Z_$][a-zA-Z0-9_$.-]*", path)
	}
	return nil
}

func ValidateCatalog(catalog string) error {
	if len(catalog) > MaxCatalogLen {
		return fmt.Errorf("invalid catalog: %d bytes exceeds the %d-byte limit", len(catalog), MaxCatalogLen)
	}
	if !catalogRegex.MatchString(catalog) {
		return fmt.Errorf(`invalid catalog %q: segments of ASCII [a-zA-Z0-9_][a-zA-Z0-9_\-]*, each optionally led by one ".", joined by single "/"`, catalog)
	}
	return nil
}

func ValidateStorageProvider(provider string) error { return validateStoragePart("provider", provider) }
func ValidateStorageBucket(bucket string) error     { return validateStoragePart("bucket", bucket) }

func validateStoragePart(kind, s string) error {
	if len(s) > MaxStoragePartLen {
		return fmt.Errorf("invalid storage %s: %d bytes exceeds the %d-byte limit", kind, len(s), MaxStoragePartLen)
	}
	if !storagePartRegex.MatchString(s) {
		return fmt.Errorf(`invalid storage %s %q: ASCII [a-zA-Z0-9][a-zA-Z0-9._\-]* required`, kind, s)
	}
	return nil
}
