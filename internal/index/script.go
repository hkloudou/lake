package index

import "github.com/redis/go-redis/v9"

// The index steps that must see and change several keys at once are Lua
// scripts, dispatched by go-redis's Script.Run (EVALSHA with EVAL fallback
// on a cold script cache).
// The two that work with a tsSeq share tsSeqLua (encoding.go).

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
const notifyScript = tsSeqLua + `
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
for _, key in ipairs({snapsKey, zsetKey}) do
  local top = redis.call("ZREVRANGE", key, 0, 0, "WITHSCORES")
  if top[2] then
    bump(tsseq_of_score(top[2]))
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

// listScript reads the live snapshot and the deltas past it in ONE atomic
// step: a Collect trimming absorbed entries could otherwise pair a non-atomic
// read's old snapshot with an already trimmed log. The live snapshot is the
// member of the snap zset with the highest score.
// KEYS[1] = snap zset, KEYS[2] = delta zset.
// Returns {snapURI|false, snapScore|false, [member, score, ...]}; the snap's
// score goes from one reply into the next range as the string Redis gave, so
// no Lua number formatting touches it.
const listScript = `
local top = redis.call("ZREVRANGE", KEYS[1], 0, 0, "WITHSCORES")
local min = "-inf"
if top[1] then
  min = "(" .. top[2]
end
return {top[1] or false, top[2] or false, redis.call("ZRANGEBYSCORE", KEYS[2], min, "+inf", "WITHSCORES")}
`

// deadScript reads the live snapshot and one page of what the catalog no
// longer needs, in ONE atomic step: the members of one of its zsets — the
// delta log, or the snapshots — whose score lies before the cut.
//
// The cut is the earlier of two seconds: that of the stop of the oldest
// snapshot to keep (the keep-th newest), and now less the window, by the
// clock of Redis, which is the clock every tsSeq comes from. So the newest
// keep snapshots are never returned whatever their age, nothing from inside
// the window is, and a delta is returned only when a kept snapshot holds
// it: every kept snapshot can still be brought up to date from the deltas
// after it. A catalog with fewer snapshots than keep has nothing dead.
// Reading the snapshots and the page together is what makes this true of
// every entry returned, whatever happens to the catalog a moment later.
// KEYS[1] = snap zset, KEYS[2] = the zset to page; ARGV[1] = keep,
// ARGV[2] = window seconds, ARGV[3] = lower score bound ("-inf", or "(score"
// to resume after a page), ARGV[4] = page size.
// Returns {liveSnapURI|false, liveSnapScore|false, cut, [member, score, ...]}.
const deadScript = `
local keep = tonumber(ARGV[1])
local newest = redis.call("ZREVRANGE", KEYS[1], 0, keep - 1, "WITHSCORES")
if not newest[1] then
  return {false, false, 0, {}}
end
local cut = 0
if #newest == 2 * keep then
  cut = math.max(0, math.min(math.floor(tonumber(newest[#newest])),
    tonumber(redis.call("TIME")[1]) - tonumber(ARGV[2])))
end
if cut == 0 then
  return {newest[1], newest[2], 0, {}}
end
return {newest[1], newest[2], cut, redis.call("ZRANGEBYSCORE", KEYS[2], ARGV[3], "(" .. string.format("%d", cut),
  "WITHSCORES", "LIMIT", 0, tonumber(ARGV[4]))}
`

// addSnapScript records a snapshot in the catalog's snap zset — its URI as
// the member, its stop as the score — if the delta it stops at is still in
// the catalog's log.
//
// A snapshot is saved some time after the read that computed it. If the
// catalog was deleted meanwhile, or the write the snapshot stops at was
// removed, that delta is gone and the snapshot must not come back: recorded,
// it would be read as the catalog's content. A catalog written again after a
// delete has no entry at the old stop either, because the allocator never
// issues a tsSeq twice.
//
// The live snapshot is whichever record scores highest, so a save that lands
// late with an older stop is recorded and never read. The score is computed
// here, by the expression notifyScript scores a delta with, so a snapshot
// and the delta it stops at score bit-identically.
// KEYS[1] = snap zset, KEYS[2] = delta zset; ARGV[1] = uri, ARGV[2] = the
// stop as "ts_seq". Returns 1 if recorded.
const addSnapScript = tsSeqLua + `
local ts, seq = parse_tsseq(ARGV[2])
if not ts then
  return redis.error_reply("invalid snapshot stop " .. ARGV[2])
end
local score = ts + seq / 1000000.0
if redis.call("ZCOUNT", KEYS[2], score, score) == 0 then
  return 0
end
redis.call("ZADD", KEYS[1], score, ARGV[1])
return 1
`

var (
	luaNotify  = redis.NewScript(notifyScript)
	luaList    = redis.NewScript(listScript)
	luaDead    = redis.NewScript(deadScript)
	luaAddSnap = redis.NewScript(addSnapScript)
)
