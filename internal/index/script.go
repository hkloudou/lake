package index

import "github.com/redis/go-redis/v9"

// 索引里必须同时查看并修改多个键的步骤都是 Lua 脚本，由 go-redis 的
// Script.Run 分发（用 EVALSHA，脚本缓存是冷的时回退到 EVAL）。

// notifyScript 提交一次写入：它在一步之内分配一个 TimeSeqID，并追加这个
// delta 的条目——它的 URI，放在那个 score 上。
//
// 一个 handle 只提交一次。member 就是 URI，别无其他，所以再次 notify 一个
// handle 时会在日志里找到它，并返回它已有的 tsSeq。handle 会经过那些超时
// 就重试的客户端；再追加一次，会让重试的 body 得到一个比这期间落地的那些
// 写入还要新的 tsSeq，并悄无声息地覆盖它们。只要条目还在日志里，这一点就
// 成立；如果 handle 在它的条目被移除（RemoveDelta、Collect、DeleteCatalog）
// 之后才被 notify，它会作为一次新的写入提交。
//
// 分配在每个 catalog 内是单调的：签发的 (ts, seq) 以分配器键（上次签发的
// 那一对）、快照的截止点和最新的 delta 为下限，所以 Redis 时钟回拨（NTP
// 跳变、故障切换）绝不会造出重复的一对，也绝不会造出排在快照边界上或其下
// 的写入——那样的写入会被读取跳过。一秒内 999,999 个 seq 的额度用完时，
// 分配会溢出到下一秒。
//
// KEYS[1] = delta zset，KEYS[2] = 快照 zset，KEYS[3] = 分配器键；
// ARGV[1] = uri。返回 {ts, seq}。
const notifyScript = `
-- TimeSeqIDOfScore 的 Lua 版本。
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

-- score 必须与 TimeSeqID.Score() 逐位相同：读取路径要从它里面把 tsSeq
-- 取回来。
redis.call("ZADD", zsetKey, ts + (seq / 1000000.0), member)
return {ts, seq}
`

// listScript 在同一个原子步骤里读取当前快照和它之后的 delta：否则，一次
// 正在修剪已被吸收条目的 Collect，可能让一次非原子读取的旧快照配上一份
// 已经修剪过的日志。当前快照是快照 zset 里 score 最高的 member。
// KEYS[1] = 快照 zset，KEYS[2] = delta zset。
// 返回 {snapURI|false, snapScore|false, [member, score, ...]}；快照的 score
// 以 Redis 给出的字符串原样从一次回复进入下一次的范围查询，所以 Lua 的数字
// 格式化不会碰到它。
const listScript = `
local top = redis.call("ZREVRANGE", KEYS[1], 0, 0, "WITHSCORES")
local min = "-inf"
if top[1] then
  min = "(" .. top[2]
end
return {top[1] or false, top[2] or false, redis.call("ZRANGEBYSCORE", KEYS[2], min, "+inf", "WITHSCORES")}
`

// deadScript 在同一个原子步骤里读取当前快照和 catalog 不再需要的东西中的
// 一页：它的某一个 zset——delta 日志，或者快照——里位于切割线之前的
// member。
//
// 每个快照都是一条可以安全下刀的线：它包含直到它的截止点为止的每一次
// 写入，所以读取 catalog 用不到它之前的任何东西。选中的切割线是身后还留得
// 够的最后一条：
//
//   - 最新的 keep 个截止点留下，所以它是第 keep 新的截止点，或者更旧的
//     一个。数的是截止点，不是记录：两个快照截止于同一次写入——由两个进程
//     存到两个地方——是同一个快照存了两遍，只算一次；
//   - 窗口之内的东西一个都不删，所以它是一个在窗口开始之前就截止的快照：
//     早于现在减去窗口的时刻，以 Redis 的时钟为准，每个 tsSeq 也都出自这个
//     时钟。
//
// 已失效的，是 score 低于切割线自身 score 的东西，所以比较按 tsSeq 进行，
// 不是按秒。切割线上的那个快照留下，它之后的每个 delta 也随之留下：每个
// 保留下来的快照都仍然能追到最新。截止点少于 keep 个的 catalog——不论
// keep 有多大——或者没有任何截止点早于窗口的 catalog，没有已失效的东西。
// 正因为快照和这一页是一起读出的，返回的每个条目才都满足这一点，不管片刻
// 之后 catalog 发生什么；而且切割线只会向前移动。
// KEYS[1] = 快照 zset，KEYS[2] = 要分页的 zset；ARGV[1] = keep，
// ARGV[2] = 窗口的秒数，ARGV[3] = score 下界（"-inf"，或者用 "(score" 从
// 一页之后继续），ARGV[4] = 页大小。
// 返回 {liveSnapURI|false, liveSnapScore|false, lineScore|false,
// [member, score, ...]}；切割线的 score 是 Redis 给出的字符串，所以 Lua 的
// 数字格式化不会碰到它。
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
  -- 第 keep 新的截止点：从当前快照往下走，一次一个截止点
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

// addSnapScript 把一个快照记录进 catalog 的快照 zset——它的 URI 作为
// member，它的截止点作为 score——前提是它截止的那个 delta 还在 catalog 的
// 日志里。
//
// 快照是在算出它的那次读取之后过一段时间才保存的。如果 catalog 在这期间被
// 删除，或者快照截止的那次写入被移除，那个 delta 就不在了，这个快照也绝不能
// 再回来：一旦被记录，它就会被当作 catalog 的内容读出来。删除之后重新写入
// 的 catalog 在旧的截止点上也没有条目，因为分配器从不把一个 tsSeq 签发
// 两次。
//
// 当前快照是 score 最高的那条记录，所以一次落地得晚、截止点更旧的保存会被
// 记录，但永远不会被读到。这个 score 是截止点的 TimeSeqID.Score，也就是
// notifyScript 给它截止的那个 delta 的同一个 double，所以两者的 score 逐位
// 相同。
//
// 它同时释放快照保存锁（见 LockSnap），不论有没有记录：到这一步，这次保存
// 已经结束了。到不了这一步的保存，也就是失败的保存，锁会留到自己过期。
// KEYS[1] = 快照 zset，KEYS[2] = delta zset，KEYS[3] = 快照保存锁；
// ARGV[1] = uri，ARGV[2] = 截止点的 score。已记录则返回 1。
const addSnapScript = `
redis.call("DEL", KEYS[3])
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
