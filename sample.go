package lake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/hkloudou/lake/v3/internal/utils"
)

// SampleKey is what a Sampler is asked for: one string, or a fixed-length
// tuple of strings (a tenant and a company code, say). The length is part of
// the type, so a Sampler declared for [2]string cannot be called with three
// strings, and it is a plain value that Batch can key its results by.
//
// Each element of a tuple is one name segment: it cannot be empty and cannot
// contain "/". A plain string key may be a whole catalog name, "/" included.
type SampleKey interface {
	string | [2]string | [3]string | [4]string
}

// Sampler derives a value of type T for a key of type K and caches it.
//
// A Sampler is three things: an indicator (its name), a names function that
// says which catalogs a key reads, and a loader that computes the value from
// those catalogs. Lake lists exactly the catalogs the names function returns,
// and serves the cached value only while none of them has changed — no write,
// no RemoveDelta, no DeleteCatalog since it was computed. That is the whole
// refresh rule: the loader must depend on nothing but its inputs.
//
// The value is memoised in the Redis hash "lake3:m:<indicator>", one field
// per key. It is a cache: if that Redis is unreachable the loader simply
// runs, and a loader error — or panic, reported as an error — is returned and
// never cached. Lake has no invalidation call — when the loader's logic
// changes, delete that hash or give the Sampler a new indicator.
type Sampler[K SampleKey, T any] struct {
	indicator string
	names     func(K) []string
	loader    func(context.Context, K, []*ListResult) (T, error)
}

// SampleResult is one entry of Batch's output.
type SampleResult[T any] struct {
	Value T
	Err   error
}

// NewSampler builds a reusable Sampler.
//
// indicator names the computation (same naming rules as a catalog — it is
// embedded in a Redis key). names maps a key to the catalogs it reads; loader
// receives the key and one ListResult per catalog, in the order names
// returned them. Panics on an invalid indicator or a nil function.
func NewSampler[K SampleKey, T any](indicator string, names func(key K) []string, loader func(ctx context.Context, key K, in []*ListResult) (T, error)) *Sampler[K, T] {
	if err := utils.ValidateCatalog(indicator); err != nil {
		panic(fmt.Sprintf("lake: NewSampler invalid indicator: %v", err))
	}
	if names == nil || loader == nil {
		panic("lake: NewSampler names and loader must be non-nil")
	}
	return &Sampler[K, T]{indicator: indicator, names: names, loader: loader}
}

// Sample returns the value for key: one pipelined listing of the key's
// catalogs, one HMGET, and the loader only on a miss.
func (s *Sampler[K, T]) Sample(ctx context.Context, c *Client, key K) (T, error) {
	r := s.Batch(ctx, c, []K{key})[key]
	return r.Value, r.Err
}

// sampleJob is one key on its way through Batch.
type sampleJob[K SampleKey, T any] struct {
	key     K
	field   string        // memo hash field: the key as JSON
	names   []string      // the catalogs the key reads
	inputs  []*ListResult // their listings, same order
	version string        // every input's name and state; the memo's validity token
	res     *SampleResult[T]
}

// sampleMemo is the value of a memo field. Whatever does not decode into it
// with the version the reader expects is a miss.
type sampleMemo[T any] struct {
	Version string `json:"v"`
	Data    T      `json:"d"`
}

// Batch samples many keys: every catalog they read is listed in one
// pipelined round-trip (a catalog shared by several keys is listed once),
// then one HMGET, then the loader — 10 at a time — for the misses only.
// Errors are per key.
func (s *Sampler[K, T]) Batch(ctx context.Context, c *Client, keys []K) map[K]*SampleResult[T] {
	out := make(map[K]*SampleResult[T], len(keys))
	var (
		jobs     []*sampleJob[K, T]
		catalogs []string
	)
	for _, key := range keys {
		if out[key] != nil {
			continue
		}
		res := &SampleResult[T]{}
		out[key] = res
		if c == nil {
			res.Err = errors.New("lake: Sample requires a Client")
			continue
		}
		c.emitEvent("", "Sample", map[string]any{"indicator": s.indicator, "key": key})
		field, err := sampleField(key)
		if err != nil {
			res.Err = err
			continue
		}
		names := s.names(key)
		if len(names) == 0 {
			res.Err = fmt.Errorf("lake: sampler %q reads no catalog for key %s", s.indicator, field)
			continue
		}
		jobs = append(jobs, &sampleJob[K, T]{key: key, field: field, names: names, res: res})
		catalogs = append(catalogs, names...)
	}
	if len(jobs) == 0 {
		return out
	}

	slices.Sort(catalogs)
	lists := c.BatchList(ctx, slices.Compact(catalogs))
	var (
		ready  []*sampleJob[K, T]
		fields []string
	)
	for _, j := range jobs {
		for _, name := range j.names {
			l := lists[name]
			if l.Err != nil {
				j.res.Err = fmt.Errorf("lake: sample input %q: %w", name, l.Err)
				break
			}
			j.inputs = append(j.inputs, l)
		}
		if j.res.Err != nil {
			continue
		}
		j.version = inputsVersion(j.inputs)
		ready = append(ready, j)
		fields = append(fields, j.field)
	}
	if len(ready) == 0 {
		return out
	}

	vals, err := c.sampleRdb.HMGet(ctx, c.idx.SampleKey(s.indicator), fields...).Result()
	if err != nil || len(vals) != len(ready) {
		vals = make([]any, len(ready)) // the cache cannot be read: everything is a miss
	}
	var (
		wg  sync.WaitGroup
		sem = make(chan struct{}, 10)
	)
	for i, j := range ready {
		raw, _ := vals[i].(string)
		var hit sampleMemo[T]
		// Known and accepted: a hit is decoded here, in the caller's own
		// goroutine, so a panic in T's JSON methods reaches the caller as a
		// panic of its own code does. Lake turns a panic into an error only
		// in the goroutines it starts, below, where no recover of the
		// caller's could reach it.
		if json.Unmarshal([]byte(raw), &hit) == nil && hit.Version == j.version {
			j.res.Value = hit.Data
			continue
		}
		// A slot is waited for only while the caller still wants an answer:
		// once ctx is done no further loader is started, and the keys that
		// are left get its error. (Known and accepted: a loader already
		// handed to its goroutine may still begin after that. It is given
		// the context, and stopping is its part.)
		if j.res.Err = ctx.Err(); j.res.Err != nil {
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			j.res.Err = ctx.Err()
			continue
		}
		wg.Go(func() {
			defer func() { <-sem }()
			// This goroutine is Batch's own, where the caller's recover
			// cannot reach: a panic in the loader, in T's JSON methods or in
			// an event handler becomes this key's error instead of ending
			// the process.
			defer func() {
				if r := recover(); r != nil {
					j.res.Err = fmt.Errorf("lake: sampler %q panicked: %v", s.indicator, r)
				}
			}()
			j.res.Value, j.res.Err = s.loadAndCache(ctx, c, j)
		})
	}
	wg.Wait()
	return out
}

// loadAndCache runs the loader once per (indicator, key, version) across
// concurrent callers, writes the result back best-effort, and hands every
// caller the same JSON-round-tripped value. The entry carries the version it
// was computed from, so one computed from listings taken before a write or a
// removal is simply not served afterwards — the write-back needs no barrier.
func (s *Sampler[K, T]) loadAndCache(ctx context.Context, c *Client, j *sampleJob[K, T]) (T, error) {
	raw, err := c.sampleFlight.Do(ctx, s.indicator+"\x00"+j.field+"\x00"+j.version, func() (string, error) {
		// One listing can feed several keys' loaders at once, and a Read*
		// stores the bodies it fetches on the ListResult it is given — so
		// every run reads from copies of its own. (Known and accepted: each
		// of them then fetches the deltas of a catalog they share for
		// itself. That lasts until the first read saves a snapshot, and the
		// sample is memoised after it; sharing the fetches was weighed and
		// left out.)
		in := make([]*ListResult, len(j.inputs))
		for i, l := range j.inputs {
			cp := *l
			cp.Entries = slices.Clone(l.Entries)
			in[i] = &cp
		}
		v, err := s.loader(ctx, j.key, in)
		if err != nil {
			return "", err
		}
		data, err := json.Marshal(sampleMemo[T]{Version: j.version, Data: v})
		if err != nil {
			return "", fmt.Errorf("marshal sample: %w", err)
		}
		// Known and accepted: the write-back runs under the context of the
		// caller that leads this load. If that caller gives up between the
		// loader's return and this line, the entry is not written, the event
		// below says so, and the next call computes it again. The write-back
		// is best-effort either way.
		if err := c.sampleRdb.HSet(ctx, c.idx.SampleKey(s.indicator), j.field, data).Err(); err != nil {
			c.emitEvent("", "SampleCacheError", map[string]any{"indicator": s.indicator, "key": j.key, "op": "hset", "err": err.Error()})
		}
		return string(data), nil
	})
	var memo sampleMemo[T]
	if err == nil {
		err = json.Unmarshal([]byte(raw), &memo)
	}
	return memo.Data, err
}

// sampleField checks a key and renders it as its memo hash field: the JSON
// of the string, or of the tuple, so a string key and a tuple never share a
// field. An empty element is rejected: a too-short array literal compiles
// with "" in the missing slot, and that must not quietly read some other
// catalog. So is "/" inside a tuple element: joined into a catalog name,
// ["a/b","c"] and ["a","b","c"] would be the same thing under two keys.
func sampleField[K SampleKey](key K) (string, error) {
	var parts []string
	tuple := true
	switch k := any(key).(type) {
	case string:
		parts, tuple = []string{k}, false
	case [2]string:
		parts = k[:]
	case [3]string:
		parts = k[:]
	case [4]string:
		parts = k[:]
	}
	for _, p := range parts {
		if p == "" || !utf8.ValidString(p) {
			return "", fmt.Errorf("lake: sample key %q has an empty or non-UTF-8 element", parts)
		}
		if tuple && strings.Contains(p, "/") {
			return "", fmt.Errorf(`lake: sample key %q: an element of a tuple key is one name segment, without "/"`, parts)
		}
	}
	b, err := json.Marshal(key)
	return string(b), err
}

// inputsVersion names every input and the state it was listed in. A memo
// entry is served only while this string is unchanged, so a write to any
// input recomputes, and so does a names function that starts reading
// something else.
func inputsVersion(in []*ListResult) string {
	parts := make([]string, len(in))
	for i, l := range in {
		parts[i] = l.catalog + "@" + l.last().String()
	}
	return strings.Join(parts, ",")
}
