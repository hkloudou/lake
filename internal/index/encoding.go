package index

import (
	"encoding/json"
	"fmt"

	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/internal/utils"
)

// MergeType selects how a write merges into the existing document. The
// numbers are stored — in every delta's index entry and in the handle a
// client carries — so they are fixed: a new type takes the next number, and
// none is ever renumbered or reused.
type MergeType int

const (
	MergeTypeUnknown MergeType = 0 // placeholder: the zero value of a request that set no type; never stored
	MergeTypeReplace MergeType = 1 // simple field set
	MergeTypeRFC7396 MergeType = 2 // JSON Merge Patch
)

// DecodeDeltaMember parses a delta member — the JSON array [mergeType, path,
// tsSeq, uri] the notify script writes via cjson — and verifies its score
// matches the embedded tsSeq.
func DecodeDeltaMember(member string, score float64) (*DeltaInfo, error) {
	var arr []json.RawMessage
	if err := json.Unmarshal([]byte(member), &arr); err != nil || len(arr) != 4 {
		return nil, fmt.Errorf("invalid delta member %q", member)
	}
	var mt int
	if err := json.Unmarshal(arr[0], &mt); err != nil || mt < 1 || mt > 2 {
		return nil, fmt.Errorf("invalid merge type in %q", member)
	}
	var path, tsSeqStr, uri string
	if err := json.Unmarshal(arr[1], &path); err != nil {
		return nil, fmt.Errorf("invalid path in %q: %w", member, err)
	}
	if err := utils.ValidateFieldPath(path); err != nil {
		return nil, fmt.Errorf("invalid path in %q: %w", member, err)
	}
	if err := json.Unmarshal(arr[2], &tsSeqStr); err != nil {
		return nil, fmt.Errorf("invalid tsSeq in %q: %w", member, err)
	}
	tsSeq, err := ParseTimeSeqID(tsSeqStr)
	if err != nil {
		return nil, fmt.Errorf("invalid tsSeq in %q: %w", member, err)
	}
	if tsSeq.Score() != score {
		return nil, fmt.Errorf("score mismatch in %q (member=%.6f, redis=%.6f)", member, tsSeq.Score(), score)
	}
	if err := json.Unmarshal(arr[3], &uri); err != nil || uri == "" {
		return nil, fmt.Errorf("invalid uri in %q", member)
	}
	return &DeltaInfo{Member: member, Score: score, Path: path, TsSeq: tsSeq, MergeType: MergeType(mt), URI: uri}, nil
}

// decodeSnap reads one snapshot record: a member of the catalog's snap zset
// "lake3:s:{catalog}". The member is the URI of the snapshot object and
// nothing else; the stop is the score. A member that is not a
// provider://bucket/path is an error, and so the read of a catalog whose
// live record is one fails: it is never taken for "no snapshot".
func decodeSnap(member string, score float64) (SnapInfo, error) {
	provider, bucket, _, err := objkey.ParseURI(member)
	if err == nil {
		err = utils.ValidateStorageProvider(provider)
	}
	if err == nil {
		err = utils.ValidateStorageBucket(bucket)
	}
	if err != nil {
		return SnapInfo{}, fmt.Errorf("invalid snap record %q: %w", member, err)
	}
	return SnapInfo{StopTsSeq: TimeSeqIDOfScore(score), URI: member}, nil
}

// tsSeqLua is what the index scripts share to go between a tsSeq, as text
// or as a score, and its two numbers. parse_tsseq must accept exactly what
// ParseTimeSeqID accepts: ts without a leading zero within MaxTimestamp, seq
// 1..999999. tsseq_of_score is the Lua mirror of TimeSeqIDOfScore.
const tsSeqLua = `
local function parse_tsseq(s)
  local a, b = string.match(s, "^([1-9]%d*)_([1-9]%d?%d?%d?%d?%d?)$")
  if a and tonumber(a) <= 8589934591 then
    return tonumber(a), tonumber(b)
  end
  return nil
end
local function tsseq_of_score(s)
  local score = tonumber(s)
  local ts = math.floor(score)
  return ts, math.floor((score - ts) * 1000000 + 0.5)
end
`
