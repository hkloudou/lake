package merge

import (
	"bytes"
	"strings"
	"testing"

	"github.com/hkloudou/lake/v3/internal/index"
)

func replace(path, body string) index.DeltaInfo {
	return index.DeltaInfo{MergeType: index.MergeTypeReplace, Path: path, Body: []byte(body)}
}

func patch(path, body string) index.DeltaInfo {
	return index.DeltaInfo{MergeType: index.MergeTypeRFC7396, Path: path, Body: []byte(body)}
}

// TestMerge_WritesAreAppliedInOrder：两种写入各自交给 jpatch 里对应的那
// 一种，一个接一个地应用在前一个的结果上；Lake 的 "/" 是文档本身，其他
// 字段路径原样使用。两种写入各自的语义由 jpatch 自己的测试负责。
func TestMerge_WritesAreAppliedInOrder(t *testing.T) {
	for _, tt := range []struct {
		name, base, want string
		writes           []index.DeltaInfo
	}{
		{"a replace of the document", `{"old":1}`, `{"new":1}`, []index.DeltaInfo{replace("/", `{"new":1}`)}},
		{"a replace of a field", `{"user":{"name":"Alice","age":30}}`, `{"user":{"name":"Bob","age":30}}`,
			[]index.DeltaInfo{replace("/user/name", `"Bob"`)}},
		{"a patch of the document", `{"a":1,"b":2}`, `{"b":2,"c":3}`, []index.DeltaInfo{patch("/", `{"a":null,"c":3}`)}},
		{"a patch of a field", `{"user":{"name":"Alice","age":30}}`, `{"user":{"name":"Alice","city":"NYC"}}`,
			[]index.DeltaInfo{patch("/user", `{"age":null,"city":"NYC"}`)}},
		{"a replace does not merge", `{"user":{"a":1}}`, `{"user":{"b":null}}`, []index.DeltaInfo{replace("/user", `{"b":null}`)}},
		{"one write after another", `{"a":{"b":1}}`, `{"a":{"c":2}}`,
			[]index.DeltaInfo{patch("/", `{"a":{"b":null}}`), patch("/", `{"a":{"c":2}}`)}},
		{"a later write sees the earlier one", ``, `{"a":{"b":2,"c":3}}`,
			[]index.DeltaInfo{replace("/a/b", `1`), patch("/a", `{"c":3}`), replace("/a/b", `2`)}},
	} {
		if out, err := Merge([]byte(tt.base), tt.writes); err != nil || string(out) != tt.want {
			t.Errorf("%s: got %s, %v; want %s", tt.name, out, err, tt.want)
		}
	}
}

// TestMerge_WithoutWritesIsTheBase：没有写入要应用时，base 原样返回。
func TestMerge_WithoutWritesIsTheBase(t *testing.T) {
	base := []byte(`{ "a" : 1 }`)
	if out, err := Merge(base, nil); err != nil || !bytes.Equal(out, base) {
		t.Fatalf("Merge = %s, %v", out, err)
	}
}

// TestMerge_ErrorIdentifiesOffendingDelta：一个无法应用的 delta 会让它的
// catalog 的每次读取都失败，直到它被移除，所以错误必须指明出问题的
// delta——tsSeq 和 uri——这样运维人员才能找到它，并用 RemoveDelta 把它
// 移除。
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
	for _, want := range []string{"1700000005_7", "oss://b/poison.dat"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("merge error must contain %q to be diagnosable; got: %v", want, err)
		}
	}
}

// TestMerge_WhatCannotBeAppliedFails：不是 JSON 的 body、没有 body 的写入、
// 不存在的合并类型，以及不是 JSON 的 base，都让合并失败，而不是合并出一份
// 坏文档。
func TestMerge_WhatCannotBeAppliedFails(t *testing.T) {
	for name, tt := range map[string]struct {
		base  string
		write index.DeltaInfo
		says  string
	}{
		"a replace whose body is not JSON": {`{"x":1}`, replace("/f", `{invalid`), "merge failed"},
		"a patch whose body is not JSON":   {`{"x":1}`, patch("/", `{"a":1}garbage`), "merge failed"},
		"a write without a body":           {`{}`, replace("/f", ``), "missing body"},
		"a merge type there is none of":    {`{}`, index.DeltaInfo{MergeType: 3, Path: "/f", Body: []byte(`1`)}, "unknown merge type"},
		"a base that is not JSON":          {`{"a":1`, replace("/f", `1`), "the document before these writes"},
	} {
		if out, err := Merge([]byte(tt.base), []index.DeltaInfo{tt.write}); err == nil || !strings.Contains(err.Error(), tt.says) {
			t.Errorf("%s: got %s, %v; want an error that says %q", name, out, err, tt.says)
		}
	}
}
