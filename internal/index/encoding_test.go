package index

import "testing"

// 索引条目就是一个 URI，别无其他；它的 tsSeq 就是 score——在 delta 日志里
// 是一次写入自己的 tsSeq，在快照里是截止点。
func TestDecodeEntry(t *testing.T) {
	at := TimeSeqID{Timestamp: 1700000100, SeqID: 500}
	for _, uri := range []string{
		"oss://my-bucket/acme/users/0123456789abcdef0123456789abcdef.dat",
		"oss://my-bucket/acme/users/1700000100_500.snap",
	} {
		if got, err := decodeEntry(uri, at.Score()); err != nil || got != at {
			t.Errorf("decodeEntry(%q) = %v, %v; want %v", uri, got, err, at)
		}
	}
	for _, bad := range []string{
		"", "not-a-uri", "oss://", "oss://bucket", "oss://bucket/", "://bucket/x.snap",
		"o ss://bucket/x.snap", "oss://bu cket/x.snap",
		// 早期版本存的东西：一条快照记录，以及一个 delta member，分别是
		// cjson 写出的形式和普通 JSON 的形式。
		`["1700000100_500","oss://my-bucket/acme/users/1700000100_500.snap"]`,
		`[2,"\/profile","oss:\/\/my-bucket\/users\/0123456789abcdef.dat"]`,
		`[2,"/profile","oss://my-bucket/users/0123456789abcdef.dat"]`,
	} {
		if got, err := decodeEntry(bad, at.Score()); err == nil {
			t.Errorf("decodeEntry(%q) = %v, want an error", bad, got)
		}
	}
}

// TestMergeTypeNumbersAreFixed：这些数字保存在每个 delta 对象的元数据里，
// 所以改动其中一个，就会让已经做过的每一次写入都被重新解释。
func TestMergeTypeNumbersAreFixed(t *testing.T) {
	if MergeTypeReplace != 1 || MergeTypeRFC7396 != 2 {
		t.Fatalf("merge types = %d, %d; want 1, 2", MergeTypeReplace, MergeTypeRFC7396)
	}
}
