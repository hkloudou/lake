package merge

import (
	"bytes"
	"encoding/json"
	"errors"
)

var null = []byte("null")

// node 是一个 JSON 值：要么是它写入时的文本，要么——一旦有写入进入了它——
// 是一个对象按顺序排列的成员。成员本身也是 node，所以文档只沿着写入经过的
// 路径被打开。
type node struct {
	raw     []byte         // 值写入时的原文；一旦打开就是 nil
	members []member       // 已打开对象的成员，按顺序排列；被删除的成员没有值
	index   map[string]int // 一个键在 members 中的位置
}

type member struct {
	key   string
	value *node
}

// open 把这个值拆成它的成员。不是对象的值会变成一个空对象：两种写入都这样
// 处理挡在路上的任何东西，就像 RFC 7396 处理不是对象的目标一样。
//
// 已知并接受：文档只被检查到写入打开的那些对象为止。不以 "{" 开头的值不看
// 它是不是合法 JSON，直接被替换（一份被截断成 `[1,2,` 的文档，和一个合法的
// 数组一样）；对象的 "}" 之后多出来的内容不看，写出时也不带上。文档是 Lake
// 自己保存的快照，而存储里的数据是可信的（见 README 的“限制”）。写入的
// body 来自外部，它在 apply 里整个检查过。
func (n *node) open() error {
	raw := n.raw
	if raw == nil {
		return nil
	}
	n.raw, n.members, n.index = nil, nil, map[string]int{}
	if raw[0] != '{' {
		return nil
	}
	return eachMember(raw, func(key string, value []byte) error {
		n.remove(key) // 两个成员同名时，以后一个为准
		n.index[key] = len(n.members)
		n.members = append(n.members, member{key, &node{raw: value}})
		return nil
	})
}

// eachMember 按顺序对 raw 这个对象的每个成员调用 fn。它传入的 value 就是
// 该成员写入时的原文，一字不差，fn 可以留着它。
//
// 这是唯一解析文档的地方，由标准库的解码器来做：键会被解码，值只是量出它
// 有多长。
func eachMember(raw []byte, fn func(key string, value []byte) error) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if _, err := dec.Token(); err != nil { // 即 "{"
		return err
	}
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		if !ok {
			return errors.New("an object's member has no name")
		}
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return err
		}
		if err := fn(key, value); err != nil {
			return err
		}
	}
	_, err := dec.Token() // 即 "}"
	return err
}

// member 返回已打开对象中 key 所指的成员；没有的话就添加一个，值为 null。
func (n *node) member(key string) *node {
	if i, ok := n.index[key]; ok {
		return n.members[i].value
	}
	n.index[key] = len(n.members)
	n.members = append(n.members, member{key, &node{raw: null}})
	return n.members[len(n.members)-1].value
}

func (n *node) remove(key string) {
	if i, ok := n.index[key]; ok {
		n.members[i].value = nil
		delete(n.index, key)
	}
}

// write 把这个值以 JSON 追加写出：没打开过就写它的原文，打开过就写它的
// 成员。
func (n *node) write(out *bytes.Buffer) {
	if n.raw != nil {
		out.Write(n.raw)
		return
	}
	out.WriteByte('{')
	first := true
	for _, m := range n.members {
		if m.value == nil {
			continue
		}
		if !first {
			out.WriteByte(',')
		}
		first = false
		writeKey(out, m.key)
		out.WriteByte(':')
		m.value.write(out)
	}
	out.WriteByte('}')
}

// size 是 write 会追加多少字节；有键需要转义时会少算几个。
func (n *node) size() int {
	if n.raw != nil {
		return len(n.raw)
	}
	size := len("{}")
	for _, m := range n.members {
		if m.value != nil {
			size += len(`"":,`) + len(m.key) + m.value.size()
		}
	}
	return size
}

// writeKey 把一个键作为 JSON 字符串追加写出：键里没有需要转义的内容时原样
// 写出，几乎所有的键都是这种情况。
func writeKey(out *bytes.Buffer, key string) {
	for i := 0; i < len(key); i++ {
		if c := key[i]; c < 0x20 || c > 0x7e || c == '"' || c == '\\' {
			enc := json.NewEncoder(out)
			enc.SetEscapeHTML(false)
			_ = enc.Encode(key)         // 字符串总能编码成功
			out.Truncate(out.Len() - 1) // 编码器会在末尾加一个换行
			return
		}
	}
	out.WriteByte('"')
	out.WriteString(key)
	out.WriteByte('"')
}
