package merge

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/hkloudou/lake/v3/internal/index"
)

// 本文件的测试以 RFC 7396 本身为准
// （https://www.rfc-editor.org/rfc/rfc7396）：它的示例测试用例、第 3 节的
// 示例，以及第 2 节的函数。

// TestRFC7396_AppendixA 就是附录 A "Example Test Cases"：其中的每一行，按
// 原有顺序，不增加任何内容。
func TestRFC7396_AppendixA(t *testing.T) {
	for i, tt := range []struct{ original, patch, result string }{
		{`{"a":"b"}`, `{"a":"c"}`, `{"a":"c"}`},
		{`{"a":"b"}`, `{"b":"c"}`, `{"a":"b","b":"c"}`},
		{`{"a":"b"}`, `{"a":null}`, `{}`},
		{`{"a":"b","b":"c"}`, `{"a":null}`, `{"b":"c"}`},
		{`{"a":["b"]}`, `{"a":"c"}`, `{"a":"c"}`},
		{`{"a":"c"}`, `{"a":["b"]}`, `{"a":["b"]}`},
		{`{"a":{"b":"c"}}`, `{"a":{"b":"d","c":null}}`, `{"a":{"b":"d"}}`},
		{`{"a":[{"b":"c"}]}`, `{"a":[1]}`, `{"a":[1]}`},
		{`["a","b"]`, `["c","d"]`, `["c","d"]`},
		{`{"a":"b"}`, `["c"]`, `["c"]`},
		{`{"a":"foo"}`, `null`, `null`},
		{`{"a":"foo"}`, `"bar"`, `"bar"`},
		{`{"e":null}`, `{"a":1}`, `{"e":null,"a":1}`},
		{`[1,2]`, `{"a":"b","c":null}`, `{"a":"b"}`},
		{`{}`, `{"a":{"bb":{"ccc":null}}}`, `{"a":{"bb":{}}}`},
	} {
		// RFC 比较的是文档，不是文档的文本。这个实现还保留成员的顺序，所以在
		// 这里文本也相同。
		if got := merged(t, tt.original, patch("/", tt.patch)); got != tt.result {
			t.Errorf("case %d: %s patched with %s is %s, the RFC says %s", i+1, tt.original, tt.patch, got, tt.result)
		}
	}
}

// TestRFC7396_Section3 是第 3 节的示例，文档的空白与 RFC 印出来的一致：
// 改了一个标题，加了一个成员，删了对象内部的一个成员，替换了一个数组，
// 还有一个补丁没有提到的成员。
func TestRFC7396_Section3(t *testing.T) {
	const original = `{
     "title": "Goodbye!",
     "author" : {
       "givenName" : "John",
       "familyName" : "Doe"
     },
     "tags":[ "example", "sample" ],
     "content": "This will be unchanged"
   }`
	const request = `{
     "title": "Hello!",
     "phoneNumber": "+01-123-456-7890",
     "author": {
       "familyName": null
     },
     "tags": [ "example" ]
   }`
	const result = `{
     "title": "Hello!",
     "author" : {
       "givenName" : "John"
     },
     "tags": [ "example" ],
     "content": "This will be unchanged",
     "phoneNumber": "+01-123-456-7890"
   }`
	got := merged(t, original, patch("/", request))
	if !sameJSON(got, result) {
		t.Fatalf("got %s, the RFC says %s", got, result)
	}
	// 再按文本比较：成员按 RFC 的顺序，每个值保持写入时的样子。
	if want := `{"title":"Hello!","author":{"givenName":"John"},"tags":[ "example" ],"content":"This will be unchanged","phoneNumber":"+01-123-456-7890"}`; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

// TestRFC7396_Section2 逐个分支地走一遍第 2 节的函数，再走一遍函数下方的
// 正文所说的由此得出的结论。
func TestRFC7396_Section2(t *testing.T) {
	for _, tt := range []struct{ rule, target, patch, want string }{
		// 分支："if Patch is an Object: if Target is not an Object: Target = {}"
		{"a target that is a number is ignored", `5`, `{"a":1}`, `{"a":1}`},
		{"a target that is a string is ignored", `"s"`, `{"a":1}`, `{"a":1}`},
		{"a target that is true is ignored", `true`, `{"a":1}`, `{"a":1}`},
		{"a target that is null is ignored", `null`, `{"a":1}`, `{"a":1}`},
		{"a target that is an array is ignored", `[{"a":0}]`, `{"a":1}`, `{"a":1}`},
		{"and an empty patch then leaves an empty object", `[1,2]`, `{}`, `{}`},
		// 分支："if Value is null: if Name exists in Target: remove the Name/Value pair"
		{"null removes a member", `{"a":1,"b":2}`, `{"a":null}`, `{"b":2}`},
		{"null for a member that is not there does nothing", `{"b":2}`, `{"a":null}`, `{"b":2}`},
		{"null removes a member whose own value is null", `{"a":null,"b":2}`, `{"a":null}`, `{"b":2}`},
		// 分支："else: Target[Name] = MergePatch(Target[Name], Value)"
		{"a member is patched, not replaced", `{"a":{"x":1,"y":2}}`, `{"a":{"y":3}}`, `{"a":{"x":1,"y":3}}`},
		{"a member that is not there starts from nothing", `{}`, `{"a":{"x":1}}`, `{"a":{"x":1}}`},
		{"so the nulls of a new member name nothing and are not kept", `{}`, `{"a":{"x":null,"y":1}}`, `{"a":{"y":1}}`},
		{"at any depth", `{"k":0}`, `{"a":{"b":{"c":{"d":null}}}}`, `{"k":0,"a":{"b":{"c":{}}}}`},
		{"a member that is not an object is ignored like any target", `{"a":[1,2]}`, `{"a":{"x":1}}`, `{"a":{"x":1}}`},
		// 分支："else: return Patch"——“结果总是用整个补丁替换整个目标”
		{"a patch that is null replaces the target", `{"a":1}`, `null`, `null`},
		{"a patch that is a number replaces the target", `{"a":1}`, `5`, `5`},
		{"a patch that is an array replaces the target", `{"a":1}`, `[1,{"x":2}]`, `[1,{"x":2}]`},
		{"a member that is an array replaces the member", `{"a":{"x":1}}`, `{"a":[1]}`, `{"a":[1]}`},
		// “对于不是对象的目标，不可能只给它的一部分打补丁，比如只替换数组中的
		// 某几个值”
		{"an array is not merged with an array", `{"a":[1,2,3]}`, `{"a":[9]}`, `{"a":[9]}`},
		// 整个补丁：数组内部不会被查看，所以数组里的 null，或者数组里的对象里
		// 的 null，都是值，会保留下来。
		{"a null in an array stays", `{}`, `{"a":[null,1]}`, `{"a":[null,1]}`},
		{"a null member of an object in an array stays", `{}`, `{"a":[{"b":null,"c":1}]}`, `{"a":[{"b":null,"c":1}]}`},
		{"in a patch that is an array too", `{"a":1}`, `[{"b":null}]`, `[{"b":null}]`},
		// “即使目标实现允许多个同名的 name/value 对，对这类对象执行
		// MergePatch 操作的结果也没有定义。”在这里：目标里同名的两个，后一个
		// 才是实际存在的成员；补丁里同名的两个，一个接一个地应用。
		{"one name twice in the target", `{"a":1,"b":2,"a":3}`, `{"c":4}`, `{"b":2,"a":3,"c":4}`},
		{"one name twice in the patch", `{"a":{"x":1}}`, `{"a":{"y":2},"a":{"z":3}}`, `{"a":{"x":1,"y":2,"z":3}}`},
		{"set and then removed in one patch", `{"a":1}`, `{"a":2,"a":null}`, `{}`},
	} {
		if got := merged(t, tt.target, patch("/", tt.patch)); got != tt.want {
			t.Errorf("%s: %s patched with %s is %s, want %s", tt.rule, tt.target, tt.patch, got, tt.want)
		}
	}
}

// TestRFC7396_AtAField：在某个路径上打补丁，就是以该路径上的值为目标执行
// RFC 的函数。不存在的值，或者不是对象的值，就是那个 "is not an Object"
// 的目标。
func TestRFC7396_AtAField(t *testing.T) {
	for _, tt := range []struct{ name, base, path, patch, want string }{
		{"a field", `{"user":{"name":"Alice","age":30},"settings":{}}`, "/user", `{"age":31,"city":"NYC"}`,
			`{"user":{"name":"Alice","age":31,"city":"NYC"},"settings":{}}`},
		{"a field two levels down", `{"data":{"user":{"name":"Bob"}}}`, "/data/user", `{"email":"bob@example.com"}`,
			`{"data":{"user":{"name":"Bob","email":"bob@example.com"}}}`},
		{"a field that is not there", `{"other":"data"}`, "/user", `{"name":"Charlie"}`, `{"other":"data","user":{"name":"Charlie"}}`},
		{"a removal inside the field", `{"user":{"name":"Alice","age":30,"city":"LA"}}`, "/user", `{"age":null}`, `{"user":{"name":"Alice","city":"LA"}}`},
		{"only removals, into a field that is not there", `{}`, "/user", `{"age":null}`, `{"user":{}}`},
		{"a field that is null", `{"user":null}`, "/user", `{"a":1}`, `{"user":{"a":1}}`},
		{"a field that is a number", `{"user":5}`, "/user", `{"a":1}`, `{"user":{"a":1}}`},
		{"a field that is an array", `{"user":[1]}`, "/user", `{"a":1}`, `{"user":{"a":1}}`},
		// 补丁不是对象时，它就是这个字段的整个新值。
		// 在某个路径上，null 也和其他任何值一样：字段是 null，而不是消失。
		{"a patch that is null", `{"user":{"x":2},"k":1}`, "/user", `null`, `{"user":null,"k":1}`},
		{"a patch that is an array", `{"user":{"x":2}}`, "/user/tags", `[1,{"a":null}]`, `{"user":{"x":2,"tags":[1,{"a":null}]}}`},
	} {
		if got := merged(t, tt.base, patch(tt.path, tt.patch)); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.name, got, tt.want)
		}
	}
}

// TestRFC7396_OntoNull：这里每一项都是两次各自合法的写入，第一次在第二次
// 打补丁的位置留下了 null。它们必须按 RFC 说的那样合并——null 是一个不是
// 对象的目标——而不能让这个 catalog 的每次读取都失败。
func TestRFC7396_OntoNull(t *testing.T) {
	for _, tt := range []struct {
		name, base string
		writes     []index.DeltaInfo
		want       string
	}{
		{"a field replaced by null, then patched", `{}`, []index.DeltaInfo{replace("/user", `null`), patch("/user", `{"a":1}`)}, `{"user":{"a":1}}`},
		{"the document replaced by null, then patched", `{}`, []index.DeltaInfo{replace("/", `null`), patch("/", `{"a":1}`)}, `{"a":1}`},
		{"a field patched with null, then patched", `{"user":{"x":2}}`, []index.DeltaInfo{patch("/user", `null`), patch("/user", `{"a":1}`)}, `{"user":{"a":1}}`},
		{"the document patched with null, then written into", `{"x":2}`, []index.DeltaInfo{patch("/", `null`), replace("/a/b", `1`)}, `{"a":{"b":1}}`},
	} {
		if got := merged(t, tt.base, tt.writes...); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.name, got, tt.want)
		}
	}
}

// TestRFC7396_PatchesCannotBeCombined 说明了 Merge 为什么一个接一个地应用
// 补丁，而从不先把两个折叠成一个。用第二个补丁去修补第一个补丁，看起来是
// 合并它们的办法，其实不是：第一个补丁里的 null 表示删除，而作为第二个
// 补丁的目标时，它只是一个会被替换掉的值，于是这次删除丢了，被它删掉的
// 内容又回来了。
func TestRFC7396_PatchesCannotBeCombined(t *testing.T) {
	const doc, first, second = `{"k":{"old":2}}`, `{"k":null}`, `{"k":{"a":1}}`

	oneAfterAnother := merged(t, doc, patch("/", first), patch("/", second))
	if oneAfterAnother != `{"k":{"a":1}}` {
		t.Fatalf("one after another: %s", oneAfterAnother)
	}
	combined := merged(t, first, patch("/", second))
	if folded := merged(t, doc, patch("/", combined)); folded == oneAfterAnother {
		t.Fatalf("the combined patch %s gave the same document: %s", combined, folded)
	} else if folded != `{"k":{"old":2,"a":1}}` {
		t.Fatalf("the combined patch %s gave %s", combined, folded)
	}
}

// mergePatch 是 RFC 7396 第 2 节的函数，作用在解码后的值上：这是它最直白
// 的写法，下面用它来核对真正的实现。
func mergePatch(target, patch any) any {
	p, isObject := patch.(map[string]any)
	if !isObject {
		return patch
	}
	t, isObject := target.(map[string]any)
	if !isObject {
		t = map[string]any{}
	}
	for name, value := range p {
		if value == nil {
			delete(t, name)
		} else {
			t[name] = mergePatch(t[name], value)
		}
	}
	return t
}

// TestRFC7396_AgreesWithTheRFCOnRandomDocuments 在随机文档上执行一系列随机
// 写入，两种写入都有，路径也随机，然后把结果与用直白方式做同样写入的结果
// 比较：文档解码成 Go 值，对这些值应用上面写出的 RFC 函数，Replace 则当作
// 一次赋值。
func TestRFC7396_AgreesWithTheRFCOnRandomDocuments(t *testing.T) {
	r := rand.New(rand.NewSource(7396))
	names := []string{"a", "b", "c", "user", "$x", "_y"}
	var value func(depth int) string
	value = func(depth int) string {
		switch n := r.Intn(10); {
		case n < 3 && depth > 0:
			// 一个对象里不出现重名：对于有重名的对象，RFC 说“MergePatch 操作的
			// 结果……没有定义”。
			var members []string
			for _, i := range r.Perm(len(names))[:r.Intn(4)] {
				members = append(members, fmt.Sprintf("%q:%s", names[i], value(depth-1)))
			}
			return "{" + strings.Join(members, ",") + "}"
		case n < 4 && depth > 0:
			var items []string
			for i, n := 0, r.Intn(3); i < n; i++ {
				items = append(items, value(depth-1))
			}
			return "[" + strings.Join(items, ",") + "]"
		case n < 6:
			return "null"
		case n < 7:
			return []string{"1", "-0", "1.50", "1e3", "12345678901234567890"}[r.Intn(5)]
		case n < 8:
			return []string{`"x"`, `"<a&b>"`, `""`, `"a\/b"`}[r.Intn(4)]
		default:
			return []string{"true", "false"}[r.Intn(2)]
		}
	}
	decode := func(s string) any {
		dec := json.NewDecoder(strings.NewReader(s))
		dec.UseNumber()
		var v any
		if err := dec.Decode(&v); err != nil {
			t.Fatalf("decode %s: %v", s, err)
		}
		return v
	}
	var set func(doc any, keys []string, put func(old any) any) any
	set = func(doc any, keys []string, put func(old any) any) any {
		if len(keys) == 0 {
			return put(doc)
		}
		object, isObject := doc.(map[string]any)
		if !isObject {
			object = map[string]any{}
		}
		object[keys[0]] = set(object[keys[0]], keys[1:], put)
		return object
	}

	for i := 0; i < 20000; i++ {
		base := "{}"
		if r.Intn(4) > 0 {
			base = value(3)
		}
		want := decode(base)
		var writes []index.DeltaInfo
		var said []string
		for j, n := 0, 1+r.Intn(3); j < n; j++ {
			path := "/"
			for k, depth := 0, r.Intn(4); k < depth; k++ {
				path = strings.TrimSuffix(path, "/") + "/" + names[r.Intn(len(names))]
			}
			body := value(3)
			if r.Intn(2) == 0 {
				writes = append(writes, replace(path, body))
				want = set(want, keysOf(path), func(any) any { return decode(body) })
			} else {
				writes = append(writes, patch(path, body))
				want = set(want, keysOf(path), func(old any) any { return mergePatch(old, decode(body)) })
			}
			said = append(said, fmt.Sprintf("type %d at %s: %s", writes[j].MergeType, path, body))
		}
		wantText, err := json.Marshal(want)
		if err != nil {
			t.Fatal(err)
		}
		if got := merged(t, base, writes...); !sameJSON(got, string(wantText)) {
			t.Fatalf("on %s\n  %s\n  got  %s\n  want %s", base, strings.Join(said, "\n  "), got, wantText)
		}
	}
}
