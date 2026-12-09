package index

import "github.com/redis/go-redis/v9"

// Every index mutation and the atomic read are Lua scripts, dispatched by
// go-redis's Script.Run (EVALSHA with EVAL fallback on a cold script cache).
// The two that read a tsSeq out of a value share snapScoreLua, the Lua mirror
// of DecodeSnapValue (encoding.go).

// notifyScript allocates a TimeSeqID and appends the delta member in one step.
//
// Allocation is monotonic per catalog: the issued (ts, seq) is floored by the
// allocator key (last issued pair), the snap stop and the newest delta, so a
// backwards Redis clock (NTP step, failover) can never mint a duplicate or a
// write that sorts at-or-below the snapshot bound, which reads would skip
// (and an operator's index trim would delete). When the 999,999 seq budget of a second is exhausted
// allocation spills into the next second.
//
// Notify is idempotent per uri for the dedup TTL: the committed member is
// remembered under KEYS[4] and a repeat call returns it without allocating
// again. Handles travel through clients that retry on timeouts; a naive
// re-append would give the retried body a NEWER tsSeq than writes that landed
// in between and silently overwrite them. The record outlives RemoveDelta, so
// a retry of a removed write cannot resurrect it.
//
// KEYS[1] = delta zset, KEYS[2] = snap zset, KEYS[3] = allocator key,
// KEYS[4] = dedup key; ARGV[1] = fieldPath, ARGV[2] = mergeType, ARGV[3] = uri,
// ARGV[4] = dedup TTL seconds. Returns {ts, seq}.
const notifyScript = snapScoreLua + `
local zsetKey, snapsKey, allocKey, dedupKey = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local fieldPath, mergeType, uri, dedupTTL = ARGV[1], ARGV[2], ARGV[3], ARGV[4]

local prev = redis.call("GET", dedupKey)
if prev then
  local pts, pseq = parse_tsseq(cjson.decode(prev)[3])
  return {pts, pseq}
end

local ts = tonumber(redis.call("TIME")[1])
local seq = 0
local function bump(bts, bseq)
  if bts and (bts > ts or (bts == ts and bseq > seq)) then
    ts, seq = bts, bseq
  end
end

local last = redis.call("GET", allocKey)
if last then
  bump(parse_tsseq(last))
end
local snap = redis.call("ZREVRANGE", snapsKey, 0, 0)
if snap[1] then
  local ok, arr = pcall(cjson.decode, snap[1])
  if ok and type(arr) == "table" and type(arr[1]) == "string" then
    bump(parse_tsseq(arr[1]))
  end
end
local top = redis.call("ZREVRANGE", zsetKey, 0, 0)
if top[1] then
  local ok, arr = pcall(cjson.decode, top[1])
  if ok and type(arr) == "table" and type(arr[3]) == "string" then
    bump(parse_tsseq(arr[3]))
  end
end

seq = seq + 1
if seq > 999999 then
  ts, seq = ts + 1, 1
end
if ts > 8589934591 then
  return redis.error_reply("timestamp " .. ts .. " beyond score-safe cap (server clock misconfigured?)")
end
local tsSeq = ts .. "_" .. seq
redis.call("SET", allocKey, tsSeq, "EX", 604800)

-- score MUST stay bit-identical to TimeSeqID.Score(): the read path
-- recomputes it and DecodeDeltaMember rejects a mismatch.
local member = cjson.encode({tonumber(mergeType), fieldPath, tsSeq, uri})
redis.call("ZADD", zsetKey, ts + (seq / 1000000.0), member)
redis.call("SET", dedupKey, member, "EX", dedupTTL)
return {ts, seq}
`

// listScript reads the live snapshot, the removal generation and the deltas
// past the snapshot in ONE atomic step: a Collect trimming absorbed entries
// could otherwise pair a non-atomic read's old snapshot with an already
// trimmed log. The live snapshot is the member of the snap zset with the
// highest score.
// KEYS[1] = snap zset, KEYS[2] = delta zset, KEYS[3] = removal generation.
// Returns {snapValue|false, removeGen, [member, score, ...]}; the snap's
// score goes from one reply into the next range as the string Redis gave, so
// no Lua number formatting touches it.
const listScript = `
local top = redis.call("ZREVRANGE", KEYS[1], 0, 0, "WITHSCORES")
local rg = redis.call("GET", KEYS[3]) or "0"
local min = "-inf"
if top[1] then
  min = "(" .. top[2]
end
return {top[1] or false, rg, redis.call("ZRANGEBYSCORE", KEYS[2], min, "+inf", "WITHSCORES")}
`

// deadScript reads the live snapshot and one page each of what the catalog
// no longer needs, in ONE atomic step: the delta entries and the snapshot
// records whose score lies before the cut, which is the second of the live
// snapshot's stop less the window. Everything before the cut is at or before
// the live stop, so the live snapshot holds it and no read that lists from
// now on fetches it; the live snapshot itself is at or after the cut and is
// never returned. Reading all of it together is what makes that true of
// every entry returned, whatever happens to the catalog a moment later.
// KEYS[1] = snap zset, KEYS[2] = delta zset; ARGV[1] = window seconds,
// ARGV[2] = lower score bound of the delta page and ARGV[3] of the snapshot
// page ("-inf", "(score" to resume after a page, "+inf" for no page),
// ARGV[4] = page size.
// Returns {snapValue|false, cut, [member, score, ...], [member, score, ...]}.
const deadScript = `
local top = redis.call("ZREVRANGE", KEYS[1], 0, 0, "WITHSCORES")
if not top[1] then
  return {false, 0, {}, {}}
end
local cut = math.floor(tonumber(top[2])) - tonumber(ARGV[1])
if cut <= 0 then
  return {top[1], 0, {}, {}}
end
local max, n = "(" .. string.format("%d", cut), tonumber(ARGV[4])
return {top[1], cut,
  redis.call("ZRANGEBYSCORE", KEYS[2], ARGV[2], max, "WITHSCORES", "LIMIT", 0, n),
  redis.call("ZRANGEBYSCORE", KEYS[1], ARGV[3], max, "WITHSCORES", "LIMIT", 0, n)}
`

// addSnapScript records a snapshot in the catalog's snap zset, scored by its
// stop, if it was computed under the catalog's current removal generation: a
// RemoveDelta or DeleteCatalog that interleaved between the read and this
// save would otherwise be undone by a snapshot that still holds what was
// removed. The live snapshot is whichever record scores highest, so a save
// that lands late with an older stop is recorded and never read.
// The score is computed here, by the expression notifyScript scores a delta
// with, so a snapshot and the delta it stops at score bit-identically.
// KEYS[1] = snap zset, KEYS[2] = removal generation; ARGV[1] = value,
// ARGV[2] = the removal generation the snapshot was computed under.
// Returns 1 if recorded.
const addSnapScript = snapScoreLua + `
local score = snap_score(ARGV[1])
if not score then
  return redis.error_reply("undecodable snap value")
end
if (redis.call("GET", KEYS[2]) or "0") ~= ARGV[2] then
  return 0
end
redis.call("ZADD", KEYS[1], score, ARGV[1])
return 1
`

// removeDeltaScript removes the one entry whose embedded tsSeq matches, and
// bumps the catalog's removal generation first — Lua does not roll back, so
// a failing INCR (hand-corrupted value) must fail while the delta is still
// present. KEYS[1] = delta zset, KEYS[2] = removal generation; ARGV[1] =
// score, ARGV[2] = tsSeq. Returns 1 if removed.
const removeDeltaScript = `
for _, m in ipairs(redis.call("ZRANGEBYSCORE", KEYS[1], ARGV[1], ARGV[1])) do
  local ok, arr = pcall(cjson.decode, m)
  if ok and type(arr) == "table" and arr[3] == ARGV[2] then
    redis.call("INCR", KEYS[2])
    redis.call("ZREM", KEYS[1], m)
    return 1
  end
end
return 0
`

// deleteCatalogScript drops a catalog's delta log, snapshot records and
// allocator atomically, bumping the removal generation first (same reasoning
// as removeDeltaScript; and bumped rather than deleted so a read in flight
// cannot AddSnap its pre-delete snapshot back). A catalog with no state
// returns 0 and mints nothing. KEYS[1] = snap zset, KEYS[2] = delta zset,
// KEYS[3] = allocator key, KEYS[4] = removal generation.
const deleteCatalogScript = `
if redis.call("EXISTS", KEYS[1], KEYS[2], KEYS[3]) == 0 then
  return 0
end
redis.call("INCR", KEYS[4])
redis.call("DEL", KEYS[1], KEYS[2], KEYS[3])
return 1
`

var (
	luaNotify        = redis.NewScript(notifyScript)
	luaList          = redis.NewScript(listScript)
	luaDead          = redis.NewScript(deadScript)
	luaAddSnap       = redis.NewScript(addSnapScript)
	luaRemoveDelta   = redis.NewScript(removeDeltaScript)
	luaDeleteCatalog = redis.NewScript(deleteCatalogScript)
)
