package merge

import (
	"strings"
	"testing"

	"github.com/hkloudou/lake/v3/internal/index"
)

// A single unappliable delta fails the whole merge (it is replayed on every
// read). The error must name the offending delta — tsSeq and uri — so an
// operator can locate it and remove it with RemoveDelta.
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

func delta(mt index.MergeType, path, body string) index.DeltaInfo {
	return index.DeltaInfo{MergeType: mt, Path: path, Body: []byte(body)}
}
