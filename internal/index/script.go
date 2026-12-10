package index

import "github.com/redis/go-redis/v9"

// The index steps that must see and change several keys at once are Lua
// scripts, dispatched by go-redis's Script.Run (EVALSHA with EVAL fallback
// on a cold script cache).

// notifyScript commits a write: it allocates a TimeSeqID and appends the
// delta's entry — its URI, at that score — in one step.
//
// A handle is committed once. The member is the URI and nothing else, so
// notifying a handle again finds it in the log and returns the tsSeq it has.
// Handles travel through clients that retry on timeouts; appending again
// would give the retried body a NEWER tsSeq than the writes that landed in
// between and silently overwrite them. This holds for as long as the entry
// is in the log; a handle notified after its entry was removed (RemoveDelta,
// Collect, DeleteCatalog) is committed as a new write.
//
// Allocation is monotonic per catalog: the issued (ts, seq) is floored by the
// allocator key (last issued pair), the snap stop and the newest delta, so a
// backwards Redis clock (NTP step, failover) can never mint a duplicate or a
// write that sorts at-or-below the snapshot bound, which reads would skip.
// When the 999,999 seq budget of a second is exhausted allocation spills
// into the next second.
//
// KEYS[1] = delta zset, KEYS[2] = snap zset, KEYS[3] = allocator key;
// ARGV[1] = uri. Returns {ts, seq}.
const notifyScript = `
-- The Lua mirror of TimeSeqIDOfScore.
local function tsseq_of_score(s)
  local score = tonumber(s)
  local ts = math.floor(score)
  return ts, math.floor((score - ts) * 1000000 + 0.5)
end

local zsetKey, snapsKey, allocKey = KEYS[1], KEYS[2], KEYS[3]
local member = ARGV[1]

local committed = redis.call("ZSCORE", zsetKey, member)
if committed then
  return {tsseq_of_score(committed)}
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
  local lts, lseq = string.match(last, "^(%d+)_(%d+)$")
  bump(tonumber(lts), tonumber(lseq))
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
redis.call("SET", allocKey, ts .. "_" .. seq, "EX", 604800)

-- The score MUST stay bit-identical to TimeSeqID.Score(): the read path
-- takes the tsSeq back out of it.
redis.call("ZADD", zsetKey, ts + (seq / 1000000.0), member)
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
// delta log, or the snapshots — that lie before the line.
//
// Every snapshot is a line that is safe to cut at: it holds every write up
// to its stop, so nothing before it is needed to read the catalog. The line
// chosen is the last one that leaves enough behind it:
//
//   - the newest keep stops stay, so it is the keep-th newest stop or an
//     older one. Stops are counted, not records: two snapshots that stop at
//     the same write — saved by two processes to two places — are one
//     snapshot twice, and count once;
//   - nothing from inside the window goes, so it is a snapshot that stops
//     before the window begins: before now less the window, by the clock of
//     Redis, which is the clock every tsSeq comes from.
//
// Dead is what scores below the line's own score, so the comparison is by
// tsSeq, not by second. The line's snapshot stays, and with it every delta
// after it: each kept snapshot can still be brought up to date. A catalog
// with fewer stops than keep — however large keep is — or with none from
// before the window, has nothing dead. Reading the snapshots and the page
// together is what makes this true of every entry returned, whatever
// happens to the catalog a moment later; and the line only ever moves
// forward.
// KEYS[1] = snap zset, KEYS[2] = the zset to page; ARGV[1] = keep,
// ARGV[2] = window seconds, ARGV[3] = lower score bound ("-inf", or "(score"
// to resume after a page), ARGV[4] = page size.
// Returns {liveSnapURI|false, liveSnapScore|false, lineScore|false,
// [member, score, ...]}; the line's score is the string Redis gave, so no
// Lua number formatting touches it.
const deadScript = `
local function below(score)
  return redis.call("ZREVRANGEBYSCORE", KEYS[1], "(" .. score, "-inf", "WITHSCORES", "LIMIT", 0, 1)[2]
end

local live = redis.call("ZREVRANGE", KEYS[1], 0, 0, "WITHSCORES")
if not live[1] then
  return {false, false, false, {}}
end
local keep = tonumber(ARGV[1])
local line = false
if redis.call("ZCARD", KEYS[1]) >= keep then
  -- the keep-th newest stop: step down from the live one, a stop at a time
  local stop = live[2]
  for _ = 2, keep do
    stop = below(stop)
    if not stop then
      break
    end
  end
  local aged = below(string.format("%d", tonumber(redis.call("TIME")[1]) - tonumber(ARGV[2])))
  if stop and aged then
    line = stop
    if tonumber(aged) < tonumber(line) then
      line = aged
    end
  end
end
if not line then
  return {live[1], live[2], false, {}}
end
return {live[1], live[2], line, redis.call("ZRANGEBYSCORE", KEYS[2], ARGV[3], "(" .. line,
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
// late with an older stop is recorded and never read. The score is the
// stop's TimeSeqID.Score, the same double notifyScript gave the delta it
// stops at, so the two score bit-identically.
// KEYS[1] = snap zset, KEYS[2] = delta zset; ARGV[1] = uri, ARGV[2] = the
// stop's score. Returns 1 if recorded.
const addSnapScript = `
if redis.call("ZCOUNT", KEYS[2], ARGV[2], ARGV[2]) == 0 then
  return 0
end
redis.call("ZADD", KEYS[1], ARGV[2], ARGV[1])
return 1
`

var (
	luaNotify  = redis.NewScript(notifyScript)
	luaList    = redis.NewScript(listScript)
	luaDead    = redis.NewScript(deadScript)
	luaAddSnap = redis.NewScript(addSnapScript)
)
