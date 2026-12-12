package merge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/hkloudou/lake/v3/internal/index"
)

func delta(mt index.MergeType, path, body string) index.DeltaInfo {
	return index.DeltaInfo{MergeType: mt, Path: path, Body: []byte(body)}
}

func replace(path, body string) index.DeltaInfo { return delta(index.MergeTypeReplace, path, body) }
func patch(path, body string) index.DeltaInfo   { return delta(index.MergeTypeRFC7396, path, body) }

// merged 把这些写入应用到 base 上，以文本形式返回得到的文档。
func merged(t *testing.T, base string, writes ...index.DeltaInfo) string {
	t.Helper()
	out, err := Merge([]byte(base), writes)
	if err != nil {
		t.Fatalf("Merge(%s): %v", base, err)
	}
	return string(out)
}

// sameJSON 报告 a 和 b 是否是同一个 JSON 值：成员顺序不限，不计空白，数字
// 按写出来的样子比较。
func sameJSON(a, b string) bool {
	decode := func(s string) (v any, ok bool) {
		dec := json.NewDecoder(strings.NewReader(s))
		dec.UseNumber()
		return v, dec.Decode(&v) == nil
	}
	x, okX := decode(a)
	y, okY := decode(b)
	return okX && okY && reflect.DeepEqual(x, y)
}

func TestMerge_Replace(t *testing.T) {
	for _, tt := range []struct{ name, base, path, body, want string }{
		{"the whole document", `{"old":"data"}`, "/", `{"new":"data"}`, `{"new":"data"}`},
		{"a field", `{"user":{"name":"Alice","age":30}}`, "/user/name", `"Bob"`, `{"user":{"name":"Bob","age":30}}`},
		{"a field four levels down", `{"data":{"user":{"profile":{"city":"LA"}}}}`, "/data/user/profile/city", `"NYC"`,
			`{"data":{"user":{"profile":{"city":"NYC"}}}}`},
		{"an object where a string was", `{"user":"simple"}`, "/user", `{"name":"Alice","age":30}`, `{"user":{"name":"Alice","age":30}}`},
		{"an array where null was", `{"items":null}`, "/items", `[1,2,3]`, `{"items":[1,2,3]}`},
		{"a number", `{"user":{"age":30}}`, "/user/age", `31`, `{"user":{"age":31}}`},
		{"null is a value like any other", `{"user":{"name":"Alice"}}`, "/user/name", `null`, `{"user":{"name":null}}`},
		{"a field that is not there is added last", `{"existing":"data"}`, "/newField", `"new value"`, `{"existing":"data","newField":"new value"}`},
		{"the objects on the way are made", `{}`, "/a/b/c", `1`, `{"a":{"b":{"c":1}}}`},
		{"a body is taken whole, its nulls included", `{"user":1}`, "/user", `{"a":null,"b":[{"c":null}]}`, `{"user":{"a":null,"b":[{"c":null}]}}`},
		{"the space around a body is dropped, the space inside it kept", `{}`, "/a", " [1, 2]\n", `{"a":[1, 2]}`},
		{"on no document at all", ``, "/a", `1`, `{"a":1}`},
	} {
		if got := merged(t, tt.base, replace(tt.path, tt.body)); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.name, got, tt.want)
		}
	}
}

// TestMerge_SlashIsTheOnlySeparator：路径只在 "/" 处拆开，别处都不拆，所以
// "." 或 "-" 是键的一部分。"/a.b" 是名为 "a.b" 的成员，"/a/b" 是成员 "a"
// 的成员 "b"：这是两个不同的位置，写入其中一个不会动另一个。
func TestMerge_SlashIsTheOnlySeparator(t *testing.T) {
	const base = `{"a":{"b":1},"a.b":{"old":true}}`
	for _, tt := range []struct {
		name  string
		write index.DeltaInfo
		want  string
	}{
		{"a replace at /a/b", replace("/a/b", `9`), `{"a":{"b":9},"a.b":{"old":true}}`},
		{"a replace at /a.b", replace("/a.b", `9`), `{"a":{"b":1},"a.b":9}`},
		{"a patch at /a/b", patch("/a/b", `{"x":1}`), `{"a":{"b":{"x":1}},"a.b":{"old":true}}`},
		{"a patch at /a.b", patch("/a.b", `{"x":1}`), `{"a":{"b":1},"a.b":{"old":true,"x":1}}`},
		{"below a key with a dot", replace("/a.b/c.d", `9`), `{"a":{"b":1},"a.b":{"old":true,"c.d":9}}`},
		{"a key with a dot that is not there", replace("/v1.2", `9`), `{"a":{"b":1},"a.b":{"old":true},"v1.2":9}`},
		{"a key with a hyphen", replace("/a-b", `9`), `{"a":{"b":1},"a.b":{"old":true},"a-b":9}`},
	} {
		if got := merged(t, base, tt.write); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.name, got, tt.want)
		}
	}
}

// TestMerge_WhatIsInTheWayBecomesAnObject：写到一个不是对象的值的下面时，
// 不管那个值原来是什么，它都会被换成一个对象；写进一份不是对象的文档时也
// 一样。这样的每个序列都由各自合法的写入组成，所以其中任何一个都不能让
// 读取失败。
func TestMerge_WhatIsInTheWayBecomesAnObject(t *testing.T) {
	for _, inTheWay := range []string{`5`, `"s"`, `true`, `null`, `[1,2]`, `[]`} {
		base := `{"user":` + inTheWay + `,"k":1}`
		if got, want := merged(t, base, replace("/user/name", `"x"`)), `{"user":{"name":"x"},"k":1}`; got != want {
			t.Errorf("replace below %s: got %s, want %s", inTheWay, got, want)
		}
		if got, want := merged(t, base, patch("/user/name", `{"a":1}`)), `{"user":{"name":{"a":1}},"k":1}`; got != want {
			t.Errorf("patch below %s: got %s, want %s", inTheWay, got, want)
		}
		if got, want := merged(t, inTheWay, replace("/name", `"x"`)), `{"name":"x"}`; got != want {
			t.Errorf("replace into the document %s: got %s, want %s", inTheWay, got, want)
		}
		if got, want := merged(t, `{}`, replace("/", inTheWay), patch("/a/b", `{"c":1}`)), `{"a":{"b":{"c":1}}}`; got != want {
			t.Errorf("the document replaced by %s, then patched below: got %s, want %s", inTheWay, got, want)
		}
	}
}

// TestMerge_WhatAWriteDoesNotTouchStaysAsWritten：没有写入进入的成员，出来
// 时和进去时逐字节相同。这里的每个值，到 Go 值里走一个来回都会变，或者
// 可能会变。
func TestMerge_WhatAWriteDoesNotTouchStaysAsWritten(t *testing.T) {
	u := "\\" + "u" // 一个 JSON unicode 转义，这样拼写是为了它在到这里的途中不被任何东西解码
	for _, value := range []string{
		`12345678901234567890`,              // 超出 int64
		`9007199254740993`,                  // 超出 float64 能精确表示的范围
		`1.50`, `0.10`, `1e3`, `1E+2`, `-0`, // 数字类型保留不住的写法
		`1e400`, // 超出 float64
		`3.141592653589793238462643383279`,
		`[]`, `{}`, `null`, `{"a":null,"b":[null]}`,
		`"<a href=\"x\">&</a>"`,              // HTML 安全的编码器会转义的字符
		`"caf` + u + `00e9"`,                 // 本可以直接写成字符的转义
		`"café"`,                             // 以及这个字符本身
		`"` + u + `d83d` + u + `de00"`,       // 一个代理对
		`"` + u + `d83d"`,                    // 半个代理对：根本不是一个字符
		"\"a\xffb\"",                         // 一个不是 UTF-8 的字节
		`"a\/b"`,                             // 一个并非必需的转义
		"\"a" + string(rune(0x2028)) + "b\"", // 有些编码器会转义的字符
		`{"z":1,"a":2,"m":3}`,                // 成员不按字母顺序排列
		`{ "a" : [ 1 , 2 ] }`,                // 空白
		`{"a":1,"a":2}`,                      // 同一个名字出现两次
		`{"":1,"a.b":2,"c/d":3}`,             // 路径拼不出来的名字
	} {
		base := `{"k":` + value + `,"z":1}`
		for name, write := range map[string]index.DeltaInfo{
			"a replace of another field":    replace("/t", `1`),
			"a patch of the document":       patch("/", `{"t":1}`),
			"a patch of another field":      patch("/o", `{"t":1}`),
			"a replace below another field": replace("/o/p/q", `1`),
		} {
			if got, want := merged(t, base, write), `{"k":`+value+`,"z":1,`; !strings.HasPrefix(got, want) {
				t.Errorf("%s, with %q in the document:\n  got  %q\n  want it to begin with %q", name, value, got, want)
			}
		}
	}
}

// TestMerge_MembersKeepTheirOrder：被写入的成员留在原位，新成员排到末尾，
// 被删除后又重新设置的成员也排到末尾。
func TestMerge_MembersKeepTheirOrder(t *testing.T) {
	const base = `{"z":1,"a":2,"m":3}`
	for _, tt := range []struct {
		name   string
		writes []index.DeltaInfo
		want   string
	}{
		{"replaced in place", []index.DeltaInfo{replace("/a", `9`)}, `{"z":1,"a":9,"m":3}`},
		{"patched in place", []index.DeltaInfo{patch("/", `{"a":9}`)}, `{"z":1,"a":9,"m":3}`},
		{"a new member is last", []index.DeltaInfo{replace("/b", `9`)}, `{"z":1,"a":2,"m":3,"b":9}`},
		{"a patch's new members come in its order", []index.DeltaInfo{patch("/", `{"m":null,"q":{"y":1,"x":2},"b":0}`)}, `{"z":1,"a":2,"q":{"y":1,"x":2},"b":0}`},
		{"removed and set again", []index.DeltaInfo{patch("/", `{"a":null}`), patch("/", `{"a":5}`)}, `{"z":1,"m":3,"a":5}`},
		{"everything removed", []index.DeltaInfo{patch("/", `{"z":null,"a":null,"m":null}`)}, `{}`},
	} {
		if got := merged(t, base, tt.writes...); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.name, got, tt.want)
		}
	}
}

// TestMerge_ABodyThatIsNotJSONFails：body 是客户端上传的内容，Lake 从没
// 检查过它。不是 JSON 的 body 必须让合并失败，不论是哪种写入、在哪个路径：
// 原样放进文档的话，它会让文档、以及由它保存的快照也都不是 JSON。
func TestMerge_ABodyThatIsNotJSONFails(t *testing.T) {
	for _, body := range []string{`{invalid`, `not json`, `{"a":1}garbage`, `{"a":1}{"b":2}`, " \n", `[1,`, `'a'`} {
		for _, write := range []index.DeltaInfo{replace("/", body), replace("/f", body), patch("/", body), patch("/f/g", body)} {
			if out, err := Merge([]byte(`{"x":1}`), []index.DeltaInfo{write}); err == nil {
				t.Errorf("type %d at %s accepted the body %q: %s", write.MergeType, write.Path, body, out)
			}
		}
	}
	if _, err := Merge([]byte(`{}`), []index.DeltaInfo{replace("/f", ``)}); err == nil || !strings.Contains(err.Error(), "missing body") {
		t.Errorf("a write without a body: %v", err)
	}
	if _, err := Merge([]byte(`{}`), []index.DeltaInfo{delta(3, "/f", `1`)}); err == nil || !strings.Contains(err.Error(), "unknown merge type") {
		t.Errorf("a merge type there is none of: %v", err)
	}
}

// TestMerge_ADocumentIsNeverNestedDeeperThanItCanBeRead：encoding/json 最多
// 读 10000 层深的文档，再深就不读了。这么深的 body 单独来看是合法的，而
// 写入会把它放到路径的各个键之下：这次写入会被拒绝，和任何无法使用的 body
// 一样，这样就不会合并出一份需要解码的读取读不了的文档，也不会保存出这样
// 的快照。
func TestMerge_ADocumentIsNeverNestedDeeperThanItCanBeRead(t *testing.T) {
	arrays := func(n int) string { return strings.Repeat("[", n) + "0" + strings.Repeat("]", n) }
	objects := func(n int) string { return strings.Repeat(`{"k":`, n) + "0" + strings.Repeat("}", n) }
	for _, tt := range []struct {
		name  string
		write index.DeltaInfo
		fits  bool
	}{
		{"the deepest document there is, as the document", replace("/", arrays(maxDepth)), true},
		{"one level more is not JSON to the decoder", replace("/", arrays(maxDepth+1)), false},
		{"a field takes one level", replace("/a", arrays(maxDepth-1)), true},
		{"so the deepest value does not fit under it", replace("/a", arrays(maxDepth)), false},
		{"three keys take three", replace("/a/b/c", arrays(maxDepth-3)), true},
		{"and no less", replace("/a/b/c", arrays(maxDepth-2)), false},
		{"a patch at a field", patch("/a", objects(200)), true},
		{"a patch too deep for its field", patch("/a", objects(maxDepth)), false},
		{"an array in a patch counts too", patch("/a/b", `{"x":`+arrays(maxDepth-2)+`}`), false},
	} {
		out, err := Merge([]byte(`{"z":1}`), []index.DeltaInfo{tt.write})
		switch {
		case tt.fits && err != nil:
			t.Errorf("%s: %v", tt.name, err)
		case tt.fits:
			var doc any
			if err := json.Unmarshal(out, &doc); err != nil {
				t.Errorf("%s: merged, and the document cannot be read: %v", tt.name, err)
			}
		case err == nil:
			t.Errorf("%s: merged into a document of %d bytes; json.Valid says %v", tt.name, len(out), json.Valid(out))
		}
	}
	// 补丁落在目标的成员所在的位置，所以用同样的方式度量。（合并这么深的
	// 补丁很慢——它要一层一层地打开——所以这里只做度量。）
	if !fits([]byte(objects(maxDepth-1)), 1) || fits([]byte(objects(maxDepth)), 1) || !fits([]byte(objects(maxDepth)), 0) {
		t.Error("a patch is not measured as a replace of the same depth is")
	}
	// 错误说明 body 哪里不对，Merge 则说明这是谁的 body。
	_, err := Merge([]byte(`{}`), []index.DeltaInfo{{MergeType: index.MergeTypeReplace, Path: "/a", Body: []byte(arrays(maxDepth)),
		TsSeq: index.TimeSeqID{Timestamp: 1700000000, SeqID: 2}, URI: "oss://b/deep.dat"}})
	for _, want := range []string{"nested too deep", "1700000000_2", "oss://b/deep.dat"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("the error must say %q: %v", want, err)
		}
	}
}

// 只要有一个无法应用的 delta，整个合并就失败（每次读取都会重放它）。错误
// 必须指明出问题的 delta——tsSeq 和 uri——这样运维人员才能找到它，并用
// RemoveDelta 把它移除。
func TestMerge_ErrorIdentifiesOffendingDelta(t *testing.T) {
	entries := []index.DeltaInfo{
		{MergeType: index.MergeTypeReplace, Path: "/ok", Body: []byte(`"v"`),
			TsSeq: index.TimeSeqID{Timestamp: 1700000000, SeqID: 1}, URI: "oss://b/good.dat"},
		{MergeType: index.MergeTypeRFC7396, Path: "/", Body: []byte(`{not json`),
			TsSeq: index.TimeSeqID{Timestamp: 1700000005, SeqID: 7}, URI: "oss://b/poison.dat"},
	}
	_, err := Merge([]byte(`{}`), entries)
	if err == nil {
		t.Fatal("expected merge to fail on the unappliable delta")
	}
	msg := err.Error()
	for _, want := range []string{"1700000005_7", "oss://b/poison.dat"} {
		if !strings.Contains(msg, want) {
			t.Errorf("merge error must contain %q to be diagnosable; got: %s", want, msg)
		}
	}
}

// TestMerge_ADocumentThatIsNotJSONFails：base 是 Lake 自己写的快照，Lake
// 信任它，所以不会事先检查；但如果一次写入进入了一份损坏的 base，结果必须
// 是一个说明问题出在文档上的错误，而不是 panic，也不是一份坏文档和写入
// 各占一半的文档。
//
// 这只说到写入打开的那些对象的内部为止。已知并接受的两种损坏不在其内
// （见 node.open），测试的后半段把它们现在的结果固定下来：不以 "{" 开头的
// base 像任何不是对象的值一样被替换，不看它是不是合法 JSON；对象的 "}"
// 之后多出来的内容被丢掉。存储里的数据是可信的。
func TestMerge_ADocumentThatIsNotJSONFails(t *testing.T) {
	for _, base := range []string{`{"a":`, `{"a":1`, `{"a" 1}`, `{"a":1,}`, `{1:2}`, `{"a":{"b":}}`, `{`} {
		for _, write := range []index.DeltaInfo{replace("/f", `1`), patch("/", `{"f":1}`), patch("/f", `{"g":1}`)} {
			out, err := Merge([]byte(base), []index.DeltaInfo{write})
			if err == nil || !strings.Contains(err.Error(), "the document before this write is not valid JSON") {
				t.Errorf("type %d at %s into %q: %s, %v", write.MergeType, write.Path, base, out, err)
			}
		}
	}
	for base, want := range map[string]string{
		`[1,2,`:          `{"f":1}`,
		`{"a":1}corrupt`: `{"a":1,"f":1}`,
	} {
		if out, err := Merge([]byte(base), []index.DeltaInfo{replace("/f", `1`)}); err != nil || string(out) != want {
			t.Errorf("a write into %q: %s, %v; want %s and no error (known and accepted)", base, out, err, want)
		}
	}
}

// TestMerge_NeverSharesMemoryWithABody：合并后的文档归调用方，可以随意
// 修改，而这些 body 仍缓存在 ListResult 上。不管一次写入把它的 body 怎么
// 用了——body 成了文档本身、成了文档的一个成员，还是成了补丁可以是的某种
// 字面量——修改结果都不能改动这个 body。
func TestMerge_NeverSharesMemoryWithABody(t *testing.T) {
	for _, tt := range []struct{ name, path, body string }{
		{"a replace of the document", "/", `{"a":1}`},
		{"a replace of a field", "/f", `{"a":1}`},
		{"a patch of the document", "/", `{"a":[1,2]}`},
		{"a patch of a field", "/f", `{"a":[1,2]}`},
		{"a patch that is null", "/", `null`},
		{"a patch that is a number", "/", `5`},
		{"a patch that is a string", "/", `"hello"`},
		{"a patch that is an array", "/", `[1,2]`},
	} {
		for _, mt := range []index.MergeType{index.MergeTypeReplace, index.MergeTypeRFC7396} {
			body := []byte(tt.body)
			out, err := Merge([]byte(`{"x":1}`), []index.DeltaInfo{{MergeType: mt, Path: tt.path, Body: body}})
			if err != nil {
				t.Fatalf("%s (type %d): %v", tt.name, mt, err)
			}
			for i := range out {
				out[i] = 'X'
			}
			if string(body) != tt.body {
				t.Errorf("%s (type %d): changing the merged document changed the body to %s", tt.name, mt, body)
			}
		}
	}
}

func TestMerge_WithoutWritesIsTheBase(t *testing.T) {
	base := []byte(`{ "a" : 1 }`)
	out, err := Merge(base, nil)
	if err != nil || !bytes.Equal(out, base) {
		t.Fatalf("Merge = %s, %v", out, err)
	}
}

func TestKeysOf(t *testing.T) {
	for path, want := range map[string][]string{
		"/":                 nil,
		"/user":             {"user"},
		"/user/profile":     {"user", "profile"},
		"/a/b/c/d/e":        {"a", "b", "c", "d", "e"},
		"/_private/$config": {"_private", "$config"},
		"/user123/item456":  {"user123", "item456"},
		"/a.b":              {"a.b"},
		"/a.b/c-d":          {"a.b", "c-d"},
	} {
		if got := keysOf(path); !reflect.DeepEqual(got, want) {
			t.Errorf("keysOf(%q) = %q, want %q", path, got, want)
		}
	}
}

// TestMerge_TheResultHoldsNoMoreMemoryThanItIs：结果归调用方保留，所以它的
// 容量就是它的长度，上下差一点——而不是所有被合并内容的大小。五十次写入
// 每次都替换整个文档，留下的是一份文档那么多的内存，不是五十份。
func TestMerge_TheResultHoldsNoMoreMemoryThanItIs(t *testing.T) {
	body := `{"blob":"` + strings.Repeat("x", 10_000) + `"}`
	var replaced, patched, grown []index.DeltaInfo
	for i := 0; i < 50; i++ {
		replaced = append(replaced, replace("/", body))
		patched = append(patched, patch("/k", body))
		grown = append(grown, replace(fmt.Sprintf("/k%d", i), body))
	}
	for name, writes := range map[string][]index.DeltaInfo{
		"the document replaced fifty times": replaced,
		"one field patched fifty times":     patched,
		"fifty fields added":                grown,
		"a key that needs escaping":         {patch("/", `{"a \"quoted\" key":1,"plain":2}`)},
	} {
		out, err := Merge([]byte(body), writes)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if spare := cap(out) - len(out); spare > len(out)/2 {
			t.Errorf("%s: %d bytes long in %d bytes of memory", name, len(out), cap(out))
		}
	}
}
