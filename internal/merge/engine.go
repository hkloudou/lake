// Package merge 把一个 catalog 的写入重放到一份基础文档上。写入有两种：
// Replace 把一个值放到某个路径上；RFC 7396 写入把一份 JSON Merge Patch
// 合并进那里已有的内容。
//
// 它只基于 encoding/json 写成，从不把文档转成 Go 值。文档始终是写入时的
// 那些字节；只有写入要进入的对象才会被拆开，一次拆一层，拆成它的成员
// （见 node）。所以没有写入碰过的部分，出来时和进去时逐字节相同——数字、
// 转义、空白、成员的顺序都不变——而且不管要应用多少次写入，文档只读一遍。
package merge

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/hkloudou/lake/v3/internal/index"
)

// Merge 按顺序把 entries 应用到 baseData 上，返回合并后的文档。entries 的
// Body 必须已经填好。结果从不与任何 entry 的 Body 共享内存，所以调用方可以
// 修改结果，而这些 body 仍缓存在 ListResult 上。
//
// 写入一个接一个地应用，每一个都应用在前一个的结果上：合并补丁不能先合成
// 一个再一次应用（TestRFC7396_PatchesCannotBeCombined）。
func Merge(baseData []byte, entries []index.DeltaInfo) ([]byte, error) {
	if len(entries) == 0 {
		return baseData, nil
	}
	doc := &node{raw: bytes.TrimSpace(baseData)}
	if len(doc.raw) == 0 {
		doc.raw = null
	}
	for _, e := range entries {
		if len(e.Body) == 0 {
			return nil, fmt.Errorf("missing body data for delta entry: path=%s, tsSeq=%s", e.Path, e.TsSeq)
		}
		if err := doc.apply(e); err != nil {
			// 指明到底是哪个 delta 出了问题：一个无法应用的 body 会让这个 catalog
			// 的每次读取都失败，而 RemoveDelta 要的就是这个 tsSeq。
			return nil, fmt.Errorf("merge failed (path=%s tsSeq=%s uri=%s type=%d): %w",
				e.Path, e.TsSeq, e.URI, e.MergeType, err)
		}
	}
	// 缓冲区按要写进去的内容的大小来分配，而不是按所有进来的内容的大小：
	// 否则，一次写入替换掉了之前那些写入所写的内容，调用方手里却还占着它们
	// 所有 body 那么多的内存。
	var out bytes.Buffer
	out.Grow(doc.size())
	doc.write(&out)
	return out.Bytes(), nil
}

// apply 执行一次写入。body 是客户端上传的内容，还没有任何东西检查过它，而
// Replace 会把它原样放进文档，所以在这里检查：否则，一个不是 JSON 的 body
// 会让文档、以及由它保存的快照也都不是 JSON。
func (n *node) apply(e index.DeltaInfo) error {
	keys := keysOf(e.Path)
	if !json.Valid(e.Body) {
		return errors.New("the body is not valid JSON")
	}
	if !fits(e.Body, len(keys)) {
		return fmt.Errorf("the body is nested too deep to stand at this path: a document goes %d levels deep at most", maxDepth)
	}
	target := n
	for _, key := range keys {
		if err := target.open(); err != nil {
			return fmt.Errorf("the document before this write is not valid JSON: %w", err)
		}
		target = target.member(key)
	}
	switch body := bytes.TrimSpace(e.Body); e.MergeType {
	case index.MergeTypeReplace:
		*target = node{raw: body}
		return nil
	case index.MergeTypeRFC7396:
		if err := target.patch(body); err != nil {
			return fmt.Errorf("the document before this write is not valid JSON: %w", err)
		}
		return nil
	default:
		return fmt.Errorf("unknown merge type: %d", e.MergeType)
	}
}

// maxDepth 是 encoding/json 读一份文档能到的最大深度。嵌套得更深的文档，
// 它的解码器会整个拒绝，尽管文档的每一部分都合法。
const maxDepth = 10000

// fits 报告 body 能否放在 depth 层对象之下，而文档仍是解码器读得了的。
// body 单独来看，在 maxDepth 层以内都合法，而写入会把它放到路径的各个键
// 之下；如果不检查，文档会合并出来、被存成快照，之后每次需要解码的读取都
// 失败，而造成这一切的那次写入已经并进了快照。
//
// 一次写入加进去的内容，最终的深度不会超过它的路径加上它自身的深度，补丁
// 也一样：补丁的成员落在目标的成员所在的位置。而且一个值的嵌套深度不可能
// 超过它长度的一半，所以几乎每个 body 不用再看第二遍就知道放得下。
func fits(body []byte, depth int) bool {
	if depth == 0 || depth+len(body)/2 < maxDepth {
		return true
	}
	under := make([]byte, 0, len(body)+2*depth)
	under = append(under, bytes.Repeat([]byte{'['}, depth)...)
	under = append(under, body...)
	under = append(under, bytes.Repeat([]byte{']'}, depth)...)
	return json.Valid(under)
}

// keysOf 把一个已校验的字段路径拆成它依次经过的键："/" 是文档本身，
// "/user/profile" 是 "user"，然后是 "profile"。"/" 是唯一的分隔符，所以键
// 原样使用。
func keysOf(path string) []string {
	if path = strings.TrimPrefix(path, "/"); path == "" {
		return nil
	}
	return strings.Split(path, "/")
}
