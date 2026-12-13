# Lake V3

[![Go Version](https://img.shields.io/badge/go-%3E%3D1.25-blue)](https://golang.org/)
[![License](https://img.shields.io/badge/license-MIT-green)](LICENSE)
[![Latest tag](https://img.shields.io/github/v/tag/hkloudou/lake?sort=semver)](https://github.com/hkloudou/lake/tags)

> Lake 是一份 JSON 文档的、按时间排序的 delta 日志：一次写入追加一个带时间序号的
> 补丁，一次读取把这些补丁按顺序合并成当前文档。delta 的 body 放在对象存储里，
> 排序用的索引放在 Redis 里；历史可以做快照，也可以裁剪。它不是数据湖，这个名字
> 只是借用了“body 放在对象存储里”这一点。

> **⚠️ 状态：尚不能用于生产。** v3 处于 alpha 阶段：在 `v3.0.0` 之前，API、对象路径
> 和 Redis 键都可能再变，并且不提供迁移办法。v2 这条线也不建议用于新的生产环境。

## 🧠 工作原理

Lake 的一个 **catalog** 就是一份 JSON 文档，但 Lake 从不整份保存它。它保存的是一份
有序的日志：**delta**（每次写入一个）和 **快照**（打包好的检查点）；一次读取把当前
快照和它之后的 delta 合并起来。

两个存储，各管各的事：

- **Redis：索引。** 每个 catalog 有一份 delta 日志和一份快照记录，各是一个 ZSet。
  两者里的一个条目都是同一种东西：一个对象的 URI，它的 score 就是它在顺序里的
  位置。索引掌管写入的*顺序*，这是单靠对象存储重建不出来的，所以它是权威数据，
  **必须持久化**。
- **对象存储：其余的一切。** 每个 delta、每个快照都是一个对象，用 URI
  `provider://bucket/path` 命名。一个 delta 的对象装着整次写入：body，以及作为
  元数据保存的“写到文档的哪里、怎么合并”。Lake 不引入任何云厂商 SDK：你传入一个
  **Resolver**，`func(kind, provider, bucket) (Storage, error)`，Lake 调用它返回的
  东西。

**一次写入分三步，字节从不经过 Lake：**

```
NewWriteHandle → 一个 UUID 对象路径 + 一个预签名 PUT URL，
                 字段路径和合并类型已签进 URL                    （不用 Redis，不用 Client）
你的客户端      → 把 body 直接 PUT 到对象存储
WriteNotify    → 一次 Lua 调用：取下一个 tsSeq，追加 URI          （不碰存储）
```

条目只在上传之后、从 `WriteNotify` 那一刻起才存在。中途放弃的上传不会出现在索引
里，最多留下一个无主对象：没有“待定”状态，也没有什么需要回滚。一个 handle 只提交
一次，重试的 notify 会找到已有的条目并返回成功，所以重试的 body 绝不会排到期间
落地的其他写入后面去。

**一次读取** 是一次原子的 Lua 调用（当前快照和它之后的条目）、经 Resolver 获取
这些对象、再做一次合并。设置了快照目标时，合并出的文档会被异步保存为下一个快照。

**派生值**（`Sampler`）和它所依据的每个 catalog 的版本一起缓存在 Redis 里，所以
只读派生值的服务，只有在其中某个 catalog 变了之后才会去碰对象存储。

### 原则

每一条都拿掉了一些东西；合起来，它们解释了 API 里为什么没有某些东西。

1. **Lake 只创造一样东西：写入的顺序。** notify 脚本读取 Redis 的时钟，分配该
   catalog 的下一个 `tsSeq` 并追加条目。文档、快照和派生值都是从这份日志推导出
   来的。
2. **名字就是全部的结构。** catalog 的名字是用 `/` 连起来的自由分段，Lake 从不
   解析它。租户、实体、“字段”都只是名字里的约定，比如 `acme/c42/orders`、
   `_common/c42/profile`。没有租户、没有 schema、没有父子关系，也不能按前缀
   列出：你写过哪些名字，你自己知道。
3. **派生值是它所读的那些 catalog 的函数。** 只要这些 catalog 都没变，它就有效，
   变了就失效。没有定时器，没有自定义判断，没有失效调用。
4. **两份真相，其余都是缓存。** 对象存储保存 body，索引 Redis 保存它们的顺序。
   快照、缓存的 body 和派生值都可以重建，直到你对某个 catalog 做了 `Collect`：
   从那以后，它保留下来的快照就是此前历史的唯一副本。
5. **固定胜过可配置。** Redis 键以 `lake3` 开头，对象路径就是 catalog 名本身，
   Sampler 不接受任何选项。只有在不同部署确实不一样的地方才留一个开关。
6. **后台什么都不跑，没被要求就什么都不删。** 没有压实，没有定时器；唯一比调用
   活得更久的 goroutine，是读取交出去的那次快照保存。
7. **调用 Lake 的程序是可信的。** 调用它的程序手里有存储的密钥和索引，它经由
   Lake 能做的事，没有一件是它不经由 Lake 做不到的。Lake 检查来自外部的东西：
   经过客户端传回的 handle、客户端上传的 body、网络给出的应答；它不防备自己的
   调用方。读取之前被改过的 `ListResult`、什么都不返回的 Resolver、无视 context
   的 loader：这些是那个程序自己要做对的事。
8. **任意多个进程，做两遍无害。** 读取、快照保存和写入同时来自许多进程，它们
   彼此互不知晓。所以每一步都可以再做一遍，由同一个进程或另一个进程来做，结果
   和只做一遍一样：两个读取方保存的快照是同一个快照；一个 handle 只要它的条目
   还在日志里，再 notify 一次还是同一次写入；一个对象再删一次仍是不存在；一个
   派生值算两次是同一个值。只发生一次的只有顺序（原则 1）。进程为了省事做的那些
   安排（在自己的读取之间共享一次获取、同一时间只保存一个 catalog 的一份快照），
   以及让多个进程里只有一个去上传同一份快照的那把锁，都只是节省，没有任何东西
   依赖它们；在分不清某一步是否已经做过的地方，就再做一遍。
9. **拿不准的，留给调用方。** 认证、租户、保留期限、body 校验、上传大小：嵌入
   Lake 的程序对每一项都已经有自己的策略。代价写在[限制](#-限制)一节里。

### 保证

事务的单位是**对一个 catalog 的一次写入**。在这个单位上，ACID 的四项都成立；
每一项靠什么成立、到哪里为止，见下表。其中持久性取决于索引 Redis 怎么落盘。

| | 保证 | 靠什么 | 到哪里为止 |
|---|------|--------|------------|
| **原子性** | 一次写入要么整个在日志里，要么不在。一个合并补丁不管改多少个字段，都是一次写入 | body 先整个上传，而且只能创建一次；提交是一次 Lua 调用，条目从那一刻起才存在 | 没有跨 catalog 的事务，也不能把几次写入合成一次 |
| **一致性** | 一次读取得到的文档，是列出那一刻已提交的全部写入按顺序合并的结果，看不到写了一半的东西 | 列出是一次原子的 Lua 调用；合并只由 tsSeq 的顺序决定 | Lake 不检查任何业务规则，提交时也不查看 body |
| **隔离性** | 同一个 catalog 上的并发写入，结果等同于按 tsSeq 一个接一个地做。一次读取用的是它列出那一刻的视图，之后的写入改变不了它；读和写互不等待 | 所有提交由同一个 Redis 主节点排序；对象创建之后不再改变 | 没有条件写入：两方各自“先读后写”，后提交的按字段盖掉先提交的。多个 catalog 不是同一时刻的切面 |
| **持久性** | body 在提交之前就已经在对象存储里；提交本身和索引 Redis 一样持久 | 对象存储，以及 Redis 的 AOF | 见下 |

**一次提交有多持久，由索引 Redis 怎么落盘决定。** 这是部署的选择，不由 Lake 定：

- 只有 RDB、没开 AOF：上一次保存之后的提交，Redis 一崩溃就全丢。
- `appendfsync everysec`（开启 AOF 后的默认值）：崩溃时，最后一两秒里已经确认的
  提交会丢。
- `appendfsync always`：先落盘、再确认，已确认的提交不因崩溃而丢；代价是每次提交
  多一次 fsync。
- 主从复制是异步的：切换到从节点时，还没复制过去的提交会丢。

丢掉的是顺序：那些写入的对象还在 bucket 里，但日志里已经没有它们（见
[限制](#-限制)里的“索引无法从对象存储重建”）。

**这些保证对存放 delta 的存储有两个要求。** OSS 后端都满足；换成别的存储时要一并
满足：

- *body 只能创建一次。* 提交之后还能改写的 body，会让一次已提交的写入事后变样。
  OSS 上的做法和它的条件见[写入](#写入)。
- *写完立刻能读到。* 上传成功之后，任何读取方都要能马上取到这个对象；最终一致的
  存储不行。

保证说的是 Lake 自己的写入和读取。`RemoveDelta` 和 `DeleteCatalog` 是你改动历史
的手段，不在其内；所需对象被 [Collect](#collect) 删掉的在途读取会失败，而不是
读错；绕过 Lake 改动存储或索引里的数据也不在其内（见[限制](#-限制)里的“存储里的
数据是可信的”）。

## 🚀 快速开始

```bash
go get github.com/hkloudou/lake/v3@latest
```

```go
package main

import (
    "bytes"
    "context"
    "fmt"
    "log"
    "net/http"
    "time"

    "github.com/hkloudou/lake/v3"
    "github.com/hkloudou/lake/v3/storage"
    "github.com/hkloudou/lake/v3/storage/cached"
    lakefile "github.com/hkloudou/lake/v3/storage/file"
    lakeoss "github.com/hkloudou/lake/v3/storage/oss"
    "github.com/redis/go-redis/v9"
)

func main() {
    // 1. 把各部分接起来。没有全局状态。
    rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
    oss, _ := lakeoss.New(lakeoss.Config{Region: "cn-hangzhou", AccessKey: ak, SecretKey: sk})

    backends := func(_ storage.Kind, provider, bucket string) (storage.Storage, error) {
        if provider != "oss" {
            return nil, fmt.Errorf("unknown provider %q", provider)
        }
        return oss.Bucket(bucket), nil
    }

    // 推荐：在 bucket 前面放一个本地目录来应答快照的读取。
    // delta 从不缓存（见“缓存”一节）。
    snapCache := lakefile.NewCache("/var/cache/lake", 5*time.Minute)
    resolve := cached.Resolver(backends, func(provider, bucket string) cached.Cache {
        return snapCache
    })

    client := lake.New(rdb, resolve, lake.WithSnapTarget("oss", "my-bucket"))
    ctx := context.Background()

    // 2. 签发一个 handle：一个对象路径和一个签好名的 PUT URL。不用 Redis，
    //    不用 Client：任何持有存储凭证的进程都能做这一步。
    h, err := lake.NewWriteHandle(ctx, lake.WriteRequest{
        Catalog:   "users",
        Path:      "/profile",
        MergeType: lake.MergeTypeReplace,
        Provider:  "oss",
        Bucket:    "my-bucket",
    }, resolve)
    if err != nil {
        log.Fatal(err)
    }

    // 3. 自己上传 body，带上 h.Upload.Headers 里的每一个请求头，并且不跟随
    //    重定向：Go 会把被重定向的 PUT 改成 GET 重发，那个 GET 的 200 会被
    //    当成上传成功。
    body := []byte(`{"name":"Alice","age":30}`)
    req, _ := http.NewRequestWithContext(ctx, h.Upload.Method, h.Upload.URL, bytes.NewReader(body))
    for k, v := range h.Upload.Headers {
        req.Header.Set(k, v)
    }
    uploader := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
        return http.ErrUseLastResponse
    }}
    resp, err := uploader.Do(req)
    if err != nil {
        log.Fatal(err)
    }
    resp.Body.Close()
    if resp.StatusCode != http.StatusOK {
        log.Fatalf("upload: %s", resp.Status) // 只有存储收下了 body 之后才 notify
    }

    // 4. 提交。这次写入就在这一刻得到它在顺序里的位置。
    if err := client.WriteNotify(ctx, h); err != nil {
        log.Fatal(err)
    }

    doc, _ := lake.ReadString(ctx, client.List(ctx, "users"))
    fmt.Println(doc)
}
```

## 📚 API 参考

### Client

```go
func New(rdb *redis.Client, resolve storage.Resolver, opts ...func(*option)) *Client
```

`rdb` 是索引 Redis，必须持久化。`resolve` 是注入存储的唯一入口。

| 选项 | 说明 |
|------|------|
| `WithSnapTarget(provider, bucket)` | 快照写到哪里。不设置就没有快照，每次读取都要重放整份日志 |
| `WithSnapMinDeltas(n)` | 当前快照之后累积到 `n` 个 delta 才保存新快照（默认 1）。一次快照要上传整份文档，所以对又大又忙的 catalog 应调大 `n`：用每次读取最多重放 `n-1` 个 delta，换掉那些上传 |
| `WithSampleCacheRedis(rdb)` | 把 Sampler 的派生值缓存（`lake3:m:*`）放到另一个可淘汰的 Redis 上 |
| `(*Client) Use(handler)` | 注册事件处理函数（见[事件](#事件)） |

Client 没有后台 goroutine，也没有什么需要关闭。`New`、各个选项构造函数和 `Use`
遇到非法参数会 panic：那是程序写错了。

- **一个 Redis DB 装一个 Lake。** 每个键都以固定前缀 `lake3` 开头。两套部署就用
  两个 DB，索引如此，派生值缓存也如此。
- **共用一个 bucket 的多个 Lake，catalog 名不能重叠。** 对象路径就是 catalog 名
  本身。
- **Redis。** 在 Redis 7 上开发和测试。严格来说只需要 `EVAL` 权限（用 `EVALSHA`，
  失败时退回完整的 `EVAL`）。索引**不支持 Redis Cluster**：一个脚本要用到一个
  catalog 的三个键，它们会落到不同的 slot。请使用单机或主从 Redis。

### 存储

```go
type Storage interface {
    // path 是 bucket 内的对象键：catalog 名、"/"、文件名。
    Get(ctx context.Context, path string) ([]byte, error)
    Put(ctx context.Context, path string, data []byte) error
}
// 存放 delta 的后端还要实现下面两个接口。
type Presigner interface { // 一个上传 URL，opts.UserMetadata 已签进去
    PresignPut(ctx context.Context, path string, opts PresignOptions) (PresignedUpload, error)
}
type MetaGetter interface { // Get，连同那份元数据：键与给出时相同，小写
    GetWithMeta(ctx context.Context, path string) (data []byte, meta map[string]string, err error)
}
type Deleter interface { // 可选：Collect 需要它
    // 对象已删除或本来就不存在时返回 nil；其他情况返回错误
    Delete(ctx context.Context, path string) error
}
type Kind uint8 // Delta | Snap：正在解析的是哪一类对象
type Resolver func(kind Kind, provider, bucket string) (Storage, error)
```

| 包 | 用法 | 能存 delta | 能删除 |
|----|------|------------|--------|
| `storage/oss` | `oss.New(oss.Config{...})`，再 `.Bucket(name)` | ✅ | ✅ |
| `storage/file` | `file.New(root)`，再 `.Bucket(name)`：只存快照 | ❌ | ✅ |
| `storage/mem` | `mem.New()`，再 `.Bucket(name)`：测试用；它返回元数据，但不能预签名 | ❌ | ✅ |
| `storage/cached` | 套在快照后端外面的装饰器（见[缓存](#缓存)） | ❌ | 取决于被包装的后端 |

你自己的存储要能存 delta，条件是：预签名上传能带上签过名的元数据，并且 GET 能把
它取回来，就像 OSS 的 `x-oss-meta-*` 和 S3 的 `x-amz-meta-*`。键由小写字母、数字
和 `-` 组成。它还要满足[保证](#保证)对存储的两个要求。

Resolver 要轻，并且可以并发调用。Client 会记住它解析过的结果，但 `NewWriteHandle`
每签发一个 handle 都会调用一次 Resolver。SDK 客户端应在闭包外面只建一次，闭包里
只做查找。

`oss.Config` 只有一个地域和一对密钥，别无其他。`Region` 是 OSS 的地域 ID
（`cn-hangzhou`、`ap-southeast-1`）：请求是为它签名的，它同时也就是地址，即 bucket
加在 `oss-{region}.aliyuncs.com` 前面。没有 endpoint 可填，所以不支持自有域名、
传输加速 endpoint 以及任何其他地址；也不支持主机名不是这种形式的地域，即金融云
的那些（`oss-cn-hzfinance`、`oss-cn-shanghai-finance-1-pub`）。

Lake 自己的请求走哪个网络，同样不是一项设置。在阿里云函数计算里，当 `FC_REGION`
指的是同一个地域时，请求发往该地域的内网主机；其他情况一律发往公网主机。
上传 URL 永远写公网主机：它是交给客户端的，而客户端可能在任何地方。

这个后端自己说 OSS 的 HTTP API，不带任何 SDK。Lake 只发四种请求：GET、PUT、
DELETE，以及给客户端上传用的 URL；四种用同一种方式签名，即放在 URL 里的 OSS V4
签名。签名由 [osssign](https://github.com/hkloudou/osssign) 来算，它只用标准库；
什么样的 bucket 名、对象路径和请求头签不出来，也以它为准。

#### 保存在 Redis 里的 provider

像“快速开始”里那样手写的 Resolver，会把 provider 的地域和密钥写进每一个
程序。`lake.Providers` 改为从一个地方取它们，即 Redis 的哈希 `lake3:providers`：
字段是 provider 的名字，也就是 URI 最前面的那一段；值是打开它所用的设置。

```bash
redis-cli HSET lake3:providers oss '{"type":"oss","region":"cn-hangzhou","accessKey":"…","secretKey":"…"}'
```

```go
// custom：只属于这台机器的 provider（一个目录、一个内存存储）。
custom := func(_ storage.Kind, provider, bucket string) (storage.Storage, error) {
    if provider == "file" {
        return files.Bucket(bucket), nil
    }
    return nil, fmt.Errorf("unknown provider %q", provider)
}

resolve, err := lake.Providers(ctx, rdb, custom, lakeoss.Type)
client := lake.New(rdb, resolve, lake.WithSnapTarget("oss", "snaps"))
```

它返回的 Resolver 按名字分两步工作：

1. **哈希里有的名字，按它的设置打开**，用设置里 `"type"` 指明的类型。此时不会去
   问自定义 Resolver，所以一个名字指什么只在一个地方说明，没有哪个程序能把它
   指到别处。
2. **其他名字交给自定义 Resolver**：那些只属于某一台机器、不该放进大家共用的
   设置里的东西。不需要就传 `nil`。

- 哈希里有、却打不开的 provider 是一个错误，绝不会落到自定义 Resolver 上：坏的
  设置不能把写入送到别的地方去。设置不是 JSON、没有写类型、或者它的类型打不开
  它，`Providers` 本身就会失败。
- 一个程序支持哪些类型，就是它列出的那些：目前是 `lakeoss.Type`，旁边可以加上你
  自己的任何 `storage.ProviderType`。属于它没有列出的类型的设置是别的程序的，
  只有在用到那个 provider 时才算错误。
- 哈希只在调用 `Providers` 时读一次。改过的设置，对改动之后启动的程序生效。
- 能读这个 Redis 的人就能读到这些设置，包括密钥。这个 Redis 本来就因为索引而
  被信任；密钥的权限不要超出这些 bucket 所需。
- 缓存套在结果外面：`cached.Resolver(resolve, policy)`。

#### 缓存

`cached.Resolver(inner, policy)` 在你的 Resolver 返回的后端的快照前面放一层缓存；
`policy(provider, bucket)` 选出用哪个缓存，返回 `nil` 表示不缓存。`Get` 读穿缓存，
`Put` 写穿缓存，所以刚保存的快照已经是热的。
`cached.Wrap(namespace, backend, cache)` 对单个 `Storage` 做同样的事。

**空快照从不进缓存。** 没有哪个快照是空的，所以后端给出的空应答是一个错误，并且
不会存到任何地方：下一次读取会再去问后端。（已知并接受：缓存在 v3.0.0-alpha.28
之前收进去的空条目会留在那里，并一直被拒绝。把那个缓存清掉即可。）

**快照缓存，delta 从不缓存。** 一个 catalog 的每次读取都要读它的快照。delta 只在
下一个快照把它吸收之前才会被读，而且是连同元数据一起读的，只缓存字节的缓存留不住
元数据：delta 直接使用 Resolver 自己的后端。两者可以共用一个 bucket。

自带两种缓存：

- **`file.NewCache(root, window)`：本地目录。** 不需要额外的服务，内存里什么都
  不放；每个实例只从 bucket 取一次快照。
- **`cached.NewRedisCache(rdb, ttl)`：所有实例共用的一个 Redis。** 一处热了，处处
  都热，代价是整份文档放在内存里。它必须是一个单独的 Redis，设置
  `maxmemory-policy allkeys-lru` 并关闭持久化，绝不能是索引 Redis：淘汰是针对整个
  服务器的，而索引不能被淘汰。

| 属性 | 索引 Redis | 缓存 Redis |
|------|------------|------------|
| 持久化 | ✅ AOF + RDB | ❌ 关闭 |
| 淘汰 | ❌ 不淘汰 | ✅ `allkeys-lru` |
| 丢了它 | 丢掉写入的顺序 | 多付一次重算 |

缓存条目用 `provider/bucket` 加对象路径来命名。如果两套部署的 Resolver 把同一个
`(provider, bucket)` 映射到不同的物理 bucket，它们就不能共用一个缓存。每个缓存
只建一次，policy 每次都返回同一个实例。

**目录缓存怎样让自己保持小。** Lake 不启动任何定时器，所以全部办法就是这些：

- *没有东西因为旧而过期。* 快照永远不变，并且在更新的快照保存之前一直是 catalog
  的当前快照，不管这要多久。
- *每个 catalog 保留它自己历史上的一个窗口。* 每写入一个条目，就删掉该 catalog
  中截止点比最新快照早 `window` 以上的那些快照。窗口是按 catalog 自己的时间线算
  的，不是按时钟：它表示一个读取方从列出 catalog 到获取它被指向的那个快照，中间
  可以花多久。小于一秒表示用默认值，五分钟。
- *`Sweep(ctx, age)` 删除 `age` 之内没被读过的文件*，针对的是那些已经没人再写的
  catalog。什么时候合适就什么时候调用，比如每晚一次。命中一个超过一小时没被碰过
  的文件，会把它的修改时间设为当前时间，所以在用的文件永远不显得旧；给 `Sweep`
  的 age 应远大于这一小时。它返回删除的文件数和剩余的字节数。
- *任何文件都可以消失或损坏而无害。* 每个文件的末尾是对其名字和内容计算的
  CRC-32C；缺失、被截断或校验不通过的文件算未命中，改由 bucket 应答。缓存写入
  失败会被忽略。

```go
cacheRDB := redis.NewClient(&redis.Options{Addr: "cache-redis:6379"}) // 可淘汰的
client := lake.New(rdb, resolve, // resolve 和 snapCache 同“快速开始”
    lake.WithSnapTarget("oss", "my-bucket"),
    lake.WithSampleCacheRedis(cacheRDB),
)

go func() { // 每天一次，删掉一周内没人读过的缓存文件
    for range time.Tick(24 * time.Hour) {
        removed, remaining, err := snapCache.Sweep(context.Background(), 7*24*time.Hour)
        log.Printf("lake cache sweep: removed=%d remaining=%dB err=%v", removed, remaining, err)
    }
}()
```

#### 用目录做快照存储

`file.New(root)` 把对象放在本地磁盘、NAS 挂载或 JuiceFS 上的 `root/bucket/path`。
文件系统不能为上传预签名，所以它只存快照，从不存 delta：

```go
files := lakefile.New("/mnt/lake")
// 在 Resolver 里：  case "file": return files.Bucket(bucket), nil
client := lake.New(rdb, resolve, lake.WithSnapTarget("file", "snaps"))
```

读同一个 catalog 的每个进程都必须看到同一棵目录树（各机器的挂载点可以不同），
并且文件系统必须区分大小写，因为 catalog 名区分大小写。

**文件后端是为缓存准备的。** 快照先写到临时文件，字节刷到磁盘，再改名到位；Lake
不同步目录。所以新名字能不能挺过一次崩溃，取决于文件系统：如果它丢了，那次写入
其实已经成功、索引里也记下了这个快照，于是该 catalog 的每次读取都会失败。只有在
文件系统自己就能让改名持久的情况下，才把 `file.New` 用作快照存储；在本地磁盘上，
请改用缓存，那里丢一个文件只是一次未命中。

### 写入

| 步骤 | 发生了什么 |
|------|------------|
| `NewWriteHandle(ctx, WriteRequest, resolve, opts...) (*WriteHandle, error)` | 选一个 UUID 对象路径，并在 `resolve(Delta, Provider, Bucket)` 上预签名一个 PUT，`Path` 和 `MergeType` 作为对象的元数据签在里面。后端必须是 `storage.Presigner` 和 `storage.MetaGetter`。不用 Redis，不用 Client |
| 调用方自己的 HTTP PUT | 发往 `handle.Upload.URL`，使用 `handle.Upload.Method`，并且原样带上 `handle.Upload.Headers` 里的每一个请求头：少一个或改一个，对象存储都会拒绝这次上传 |
| `(*Client) WriteNotify(ctx, *WriteHandle) error` | 分配 tsSeq 并追加 URI。不调用存储。可以放心重试 |

```go
type WriteRequest struct {
    Catalog   string    `json:"catalog"`
    Path      string    `json:"path"`      // "/" 表示整份文档
    MergeType MergeType `json:"mergeType"` // 1 = Replace，2 = RFC 7396
    Provider  string    `json:"provider"`  // 例如 "oss"
    Bucket    string    `json:"bucket"`
    Shard     string    `json:"shard,omitempty"` // 可选：分散 bucket 的负载（见“对象路径”）
}

type WriteHandle struct {
    Catalog string `json:"catalog"`
    URI     string `json:"uri"` // provider://bucket/key：这次写入在索引里的条目

    Upload storage.PresignedUpload `json:"upload,omitzero"` // {url, method, headers}；notify 时不需要
}
```

选项：`WithUploadTTL(d)`（默认 15 分钟）、`WithUploadContentType(ct)`。

```go
lake.MergeTypeReplace // = 1：设置 Path 处的值
lake.MergeTypeRFC7396 // = 2：在 Path 处做 JSON Merge Patch（null 表示删除）
```

这些数字随每次写入一起保存，永远不变。`Path` 和 `MergeType` 不在 handle 里：它们在
上传时签过名的请求头里（OSS 上是 `x-oss-meta-path`、`x-oss-meta-merge-type`），随
对象一起保存，读取时从那里取。

合并补丁按 [RFC 7396](https://www.rfc-editor.org/rfc/rfc7396) 的定义应用，以 `Path`
处的值为目标。两种写入都会把挡在路上的东西变成对象：写 `/user/name` 时，如果
`/user` 是数字、字符串、数组或 `null`，它会被替换成 `{"name": …}`，这和 RFC 对
“目标不是对象”的处理一样。

两种写入本身由 [jpatch](https://github.com/hkloudou/jpatch) 来做，它是从 Lake 里
独立出去的，只用标准库；两种写入的语义以它为准，RFC 自己的用例也在它的测试里。
它从不把文档变成 Go 的值：只有写入要进入的那些对象才会被拆开。没有被任何写入碰到
的部分，出来时和进去时逐字节相同：数字的每一位、字符串的转义、成员的顺序。被写的
成员留在原位，新成员排在最后。每次读取只把文档读一遍，不管要应用多少次写入。

整个模块有三个依赖：Redis 客户端、jpatch，和算 OSS 签名的
[osssign](https://github.com/hkloudou/osssign)。

**签发和提交可以是两个进程。** `NewWriteHandle` 接受的是 Resolver，不是 Client。
持有存储凭证的 API 服务器签发 handle 并以 JSON 返回；浏览器直接上传，再把 handle
传回来；持有索引 Redis 的服务把它解码并调用 `WriteNotify`。传回来的路上可以丢掉
`Upload`。

**Lake 检查什么，留给你什么。** handle 是经过一个 Lake 不信任的客户端传回来的。
`WriteNotify` 要求它的 URI 是它自己 `Catalog` 下的 delta 对象，即 catalog 名、
`/`、32 位十六进制 UUID、`.dat`，所以一个 handle 永远不能把一个 catalog 指向另一个
catalog 的对象。这次写入做什么，客户端完全够不着：字段路径和合并类型由上传的签名
定死，不在 handle 里携带。留给守护 notify 接口的一方的，是 handle 的 `Catalog`
以及 URI 里的 provider 和 bucket：在那里像签发时一样做授权。

- `Provider` 和 `Bucket` 是 ASCII 的 `[a-zA-Z0-9][a-zA-Z0-9._-]*`，各自最多 128
  字节。对象存储自己更严的规则仍然适用。
- **上传方不跟随重定向。** URL 是为一个地址签名的。跟随重定向的客户端可能在另一个
  地址把 PUT 改成 GET 重发，并把那个 GET 的 `200` 当成上传的结果。
- **一个对象只创建一次。** OSS 的 URL 签进了 `x-oss-forbid-overwrite`。上传重试时
  得到 `409 FileAlreadyExists` 表示已经成功：继续去调 `WriteNotify`。这只在从未
  开启过版本控制的 bucket 上成立（见[限制](#-限制)）。
- **body 必须是 JSON 文本，并按上传的原样保存。** 静态加密交给对象存储（OSS SSE）。
  Lake 读回来的每个 body 都要能当作 JSON 解析，所以不能上传压缩过的二进制；想省
  空间，就在 JSON 的字符串字段内部自行压缩编码。
- **Lake 不限制上传大小**，也不查看 body：见[限制](#-限制)。

### 读取

| 函数 | 说明 |
|------|------|
| `(*Client) List(ctx, catalog) *ListResult` | 当前快照和它之后的条目，一次原子的 Lua 调用 |
| `(*Client) BatchList(ctx, catalogs) map[string]*ListResult` | 对多个 catalog 做同样的事，一次往返 |
| `ReadBytes / ReadString / ReadMap(ctx, *ListResult)` | 合并后的文档 |
| `Read[T any](ctx, *ListResult) (*T, error)` | 合并后的文档，解码成 `T` |

`ListResult` 有 `LatestSnap`、`Entries` 和 `Err`，另有 `Exist()` 和
`LastUpdated()`：最新 delta 的 score，没有就是快照截止点的 score，再没有就是 0。
它的整数部分是那次变更的 Unix 秒。

```go
list := client.List(ctx, "users")
if list.Err != nil {
    return list.Err
}
profile, err := lake.Read[UserProfile](ctx, list)
```

一次 `Read*` 调用：

1. **获取** 快照和各个 delta 对象，并发进行（最多 10 个 delta 在途；第一个失败会
   取消其余的）。一次 GET 同时返回 delta 的 body 和元数据。对象为空，或者没有带上
   签名时定下的字段路径和合并类型，就是一个错误，错误里写明该 delta 的 tsSeq。
   Resolver 或后端里的 panic 会作为这次读取的错误返回。
2. **把获取到的东西留在** `ListResult` 上：每个条目的 `Path`、`MergeType` 和 `Body`，
   在此之前它们是空的。所以再读一次不会把任何 delta 取两遍。这也是为什么一个
   `ListResult` 不能并发地做 `Read*`。快照的 body 不保留。
3. **合并**，按 tsSeq 的顺序。结果和缓存里的 body 不共享内存。
4. **交出一次快照保存**，条件是设置了快照目标，并且至少合并了 `WithSnapMinDeltas`
   个条目：每个 catalog 一个脱离调用的 goroutine，最长 5 分钟。只有当快照截止处的
   那次写入还在日志里时，快照才会被记录。读取从不等待保存。

   保存之前先在索引 Redis 里取一把锁（`lake3:l:{catalog}`，一分钟后自己过期），
   取不到就不保存：多个进程同时读到同一次新写入时，只有一个上传这份快照。保存
   结束，锁就释放。保存失败（事件 `SnapshotError`）时锁留到过期，所以在这一
   分钟里，任何进程都不再为这个 catalog 尝试保存；之后的读取会再保存一份。

### Sample

`Sampler` 从一个或多个 catalog 计算出一个值并缓存它。它由三样东西组成，构造时
定死：**indicator**（这项计算的名字；字符集与 catalog 名相同）、**names** 函数
（对一个 key，给出这个值是从哪些 catalog 算出来的）和 **loader**（恰好用这些
catalog 的列出结果算出这个值）。

| API | 说明 |
|-----|------|
| `NewSampler(indicator, names, loader) *Sampler[K, T]` | 没有选项 |
| `(*Sampler[K, T]) Sample(ctx, *Client, key K) (T, error)` | 一次列出的往返 + 一次 `HMGET`；只有未命中时才运行 loader |
| `(*Sampler[K, T]) Batch(ctx, *Client, keys []K) map[K]*SampleResult[T]` | 所有 key 共用同样的两次往返（多个 key 共用的 catalog 只列出一次）；loader 一次最多跑 10 个；错误按 key 分别给出 |

```go
// 每个（租户，公司）一个风险分，由该租户自己的文档和一份所有租户共享的文档
// 算出。这种命名方式是这个应用自己的约定。
var risk = lake.NewSampler("risk",
    func(k [2]string) []string { // k = {租户, 公司}
        return []string{
            k[0] + "/" + k[1] + "/orders",
            "_common/" + k[1] + "/profile",
        }
    },
    func(ctx context.Context, k [2]string, in []*lake.ListResult) (Risk, error) {
        orders, err := lake.ReadMap(ctx, in[0]) // in[i] 是第 i 个名字的列出结果
        if err != nil {
            return Risk{}, err
        }
        profile, err := lake.ReadMap(ctx, in[1])
        if err != nil {
            return Risk{}, err
        }
        return score(orders, profile), nil
    })

r, err := risk.Sample(ctx, client, [2]string{"acme", "c42"})
out := risk.Batch(ctx, client, [][2]string{{"acme", "c42"}, {"globex", "c42"}})
```

**刷新规则只有一句话：** 只有当一个 key 所读的每个 catalog 都没变时，才返回缓存的
值；没变是指从算出它以来，没有写入、没有对最新一次写入做 `RemoveDelta`、没有
`DeleteCatalog`。在上面的例子里，写 `_common/c42/profile` 会让每个租户在该公司的
分数在下次读取时重算；写 `acme/c42/orders` 只重算 acme 的。新快照不改变任何东西。
所以 **loader 只能依赖它的输入**：如果它还读了数据库或时钟，它会一直返回第一次的
答案。

- **key。** `K` 是 `string`，或者 `[2]string`、`[3]string`、`[4]string`。元组的
  每个元素是名字的一段：不能为空，不能含 `/`。单个 `string` 的 key 可以是一整个
  catalog 名。
- **存在哪里。** 每个 indicator 一个 Redis 哈希 `lake3:m:<indicator>`，每个 key
  一个字段，没有 TTL：没有任何东西会删除字段。如果那个 Redis 连不上，或者把这个
  哈希淘汰掉了（淘汰会一次丢掉整个 indicator），就运行 loader。
- **错误。** loader 的错误或 panic 是那个 key 的错误，从不缓存；列出出错时，错误
  会写明是哪个输入失败了。
- **共享运行。** 在同一个进程内，对同一个 key、同一个版本的并发调用共享一次
  loader 运行。每个调用方只受自己的 `ctx` 约束。
- **loader 的逻辑变了，** Lake 无从知道。请删除该哈希（`DEL lake3:m:risk`）或者
  给 indicator 改名（`"risk-v2"`）。改变 names 函数的返回值则两者都不需要。

### 运维操作

| 函数 | 说明 |
|------|------|
| `(*Client) RemoveDelta(ctx, catalog, tsSeq) (bool, error)` | 从日志里移除一个条目；它的对象留着 |
| `(*Client) DeleteCatalog(ctx, catalog) (bool, error)` | 移除一个 catalog 的日志和快照记录；对象和缓存的派生值留着 |
| `(*Client) IterateSnaps(ctx, fn) error` | 用每个 catalog 的当前快照调用 `fn(catalog, snap)`，直到它返回 false |
| `(*Client) Collectable` / `Collect` | 列出 / 删除一个 catalog 不再需要的东西（见 [Collect](#collect)） |

**`RemoveDelta`** 是给“让每次读取都失败的 delta”用的。Lake 在提交时不查看 body，
所以一个无法应用的 body（不是合法 JSON、对它的路径来说嵌套太深）会让每次读取的
合并都失败，也没有快照能越过它。错误里写明了是哪个条目；把它的 `tsSeq`
（`1700000000_42`）原样传入即可。在这种情况下移除是精确的：一个从未合并成功的
delta，不可能被任何东西保留下来。

它不是用来收回一次读取正常的写入的。已经吸收了这次写入的快照会保留它。而且如果
这次写入不是 catalog 的最新一次，在途的读取仍可能保存一份带着它的快照，用它算出
的派生值也会一直返回到 catalog 的下一次写入：一个 catalog 的状态只由它最新的
tsSeq 标识。移除之后，这次写入的 handle 还可以把它再提交一次。

**`DeleteCatalog`** 一步移除日志和快照记录。在途的读取不可能用一份迟到的快照把
catalog 带回来：它截止处的那次写入已经没了。catalog 可以马上重新写入，从空文档
开始；它的 tsSeq 分配器留着，所以新的写入排在删除之前的一切之后。删除之前签发的
handle 仍然可以 notify，那次写入就会落进新的 catalog：对象还在，handle 也不会
过期。

**`IterateSnaps`** 是给备份用的：每个 `snap.URI` 都是完整的定位符。没有哪个键
列出所有 catalog，所以它用 `SCAN` 遍历 Redis 的键空间：开销与该 DB 的键总数成
正比，而且在 Redis 做 rehash 时，一个 catalog 可能被给出两次。没有快照的 catalog
不会被给出。

### Collect

每个 delta 条目、每个 delta 对象和每个快照对象都留在它落下的地方，直到程序对这个
catalog 调用 `Collect`。放着不管，索引和 bucket 会随历史一起增长：这是正确的，
因为读取只碰当前快照和它之后的 delta，但不是免费的。

```go
keep := lake.Keep{Snaps: 2, Window: 7 * 24 * time.Hour} // lake.Keep{} 就是这个意思

list, err := client.Collectable(ctx, "acme/c42/orders", keep) // 只列出，什么都不删
// list.Line、list.Deltas（TsSeq、URI）、list.Snaps（StopTsSeq、URI）

res, err := client.Collect(ctx, "acme/c42/orders", keep) // 删除 Collectable 列出的东西
// res.Deltas、res.Snaps、res.Failed
```

**在哪里切。** 每个快照都是一条可以安全下刀的线：它包含截止点之前的每一次写入，
所以读这个 catalog 不需要它之前的任何东西。`Collect` 在“身后还留得够”的最后一条
线上切：即同时满足下面两条的最新快照

- 是第 `Snaps` 新的快照，或者更旧，这样无论多旧都会留下这么多个快照。至少为 1；
  默认是 2。快照按它截止处的那次写入来计数：同一个截止点被保存了两次（由两个快照
  目标不同的进程），只算一个，两份副本都留着；
- 来自 `Window` 之前：它的截止点比现在早了超过一个窗口。窗口是一秒以上任意长度的
  `time.Duration`：`time.Minute`、`time.Hour`、三十天，按整秒计、向上取整。默认是
  七天，小于一秒的任何值都表示默认值；在 Go 里光写一个 `60` 是六十纳秒，不是
  六十秒。

已失效的，是**按 tsSeq 排在切割线之前的**每条快照记录和每个 delta 条目，连同它
指向的对象。切割线上的那个快照留着，它之后的一切也留着。

所以没有写入会丢；每个保留下来的快照仍然可以用它之后的 delta 追到最新；窗口之内的
一切都可以从一个比窗口更旧的快照重放出来。快照数少于 `Snaps` 的 catalog，或者
没有任何快照早于窗口的 catalog，没有已失效的东西：旧 delta 会一直留到包含它们的
某个快照老到超出窗口为止。

两个快照，分别在 15:26:30 和 15:27:30，现在是 17:26:30：

```
Keep{Snaps: 1, Window: 5 * time.Minute}   切割线是 15:27:30 的快照
    失效：15:26:30 的快照，以及切割线 tsSeq 之前的每个 delta
    保留：15:27:30 的快照、它截止处的那次写入、之后的每次写入

Keep{Snaps: 2, Window: 5 * time.Minute}   切割线是 15:26:30 的快照
    失效：它之前的每个 delta            保留：两个快照

Keep{Snaps: 1, Window: 3 * time.Hour}     没有快照早于窗口
    失效：无
```

对一个天天在用的 catalog，最新的快照都是今天的，所以由窗口说了算：切割线是比窗口
更旧的最新快照，从那里往后的一切都保留，包括已被取代的快照。那是这个 catalog
如何变化的一份记录，代价只是对象存储的空间。

时间用的是 tsSeq 的时间（快照的时间是它截止处那次写入的时间，不是它的文件生成的
时间），“现在”是签发 tsSeq 的 Redis 的时钟。两份列表都只来自索引：不列举任何
bucket，索引里没有记名的文件永远不会被碰。

**先删对象，再删索引。** `Collect` 先删除对象，然后才删除指向它的条目。“对象
不存在”算作已删除。其他任何失败都会保留条目、计入 `Failed`，并让 `Collect` 在
处理完其余的之后返回一个错误；下一次运行会再试。后端必须实现 `storage.Deleter`，
在 OSS 上凭证需要有删除权限。

**运行之前要知道的事**

- *`Collect` 之后，下刀处的那个快照是此前历史的唯一副本。* 存放快照的存储要和
  存放 body 的一样可靠。保留两个时，丢了当前快照的文件只是多重放一次，不会丢掉
  catalog。
- *在途的读取可能失败一次。* 一次读取如果是在比切割线更旧的快照下列出的
  catalog，可能发现它要的 delta 已经没了。它返回一个错误，绝不会返回缺了那些
  写入的文档，下一次读取就成功了。保留两个快照时，这需要在一次读取期间出现两个
  新快照。只保留一个、窗口又只有几分钟时，只需要对一个“最后一次写入早于窗口”的
  catalog 有两次重叠的读取：**窗口短的时候，至少保留两个。**
- *窗口也是一个 handle 可以被再次 notify 的时限。* 在它的条目被回收之后才到达的
  重试，会被当作一次新写入提交，而它的对象已经没了：这是一个坏 delta，会让这个
  catalog 的每次读取都失败，直到用 `RemoveDelta` 把它移除。窗口要比任何客户端
  重试 notify 的时间都长；对于一小时后才重新投递的队列，几分钟是不够的。
- *不会被回收的：* 用 `RemoveDelta` 移除的 delta 的对象、用 `DeleteCatalog` 移除的
  catalog 的对象、从未 notify 过的上传，以及保存后从未被记录的快照对象。索引里
  没有任何东西指向它们。
- *被叫停的运行，最后删掉的那些对象仍留在索引里*（已知并接受）。先删对象，之后才
  从索引里移除它们的条目；如果 `Collect` 的 context 在这两步之间结束，对象已经
  删了，条目还在。它们在切割线以下，所以没有读取会要它们；下一次运行发现对象已
  不存在，就把条目移除。
- *一次运行可能把一个已被取代的快照留给下一次*（已知并接受）。条目一次读 1000
  个，每一页从上一页最后一个 score 之后开始。同一个截止点的两条记录（由两个进程
  保存到两个地方）score 相同，如果一页恰好在它们之间结束，第二条要到下一次运行
  才被回收。不该删的东西一样也不会删。

**怎么运行。** 每晚把每个有快照的 catalog 过一遍：

```go
_ = client.IterateSnaps(ctx, func(catalog string, _ lake.SnapInfo) bool {
    res, err := client.Collect(ctx, catalog, lake.Keep{})
    if err != nil || res.Deltas+res.Snaps > 0 {
        log.Printf("lake collect %s: %+v err=%v", catalog, res, err)
    }
    return true
})
```

`Collect` 在调用方的 goroutine 里工作，一次处理一个对象。各个 catalog 互相独立，
所以可以用你自己的 goroutine 同时回收多个；同一个 catalog 同一时间只跑一个
`Collect`，也不要和它的 `DeleteCatalog` 同时跑。

## 📖 参考

### catalog 名

一段或多段，用单个 `/` 连接，最多 128 字节，区分大小写。每一段是
`\.?[a-zA-Z0-9_][a-zA-Z0-9_-]*`：ASCII 字母、数字、`_` 和 `-`，前面可以有一个
`.`（`.common`）。其他位置都不能有 `.`，所以没有哪一段看起来像文件：一个 catalog
的文件（`users/1700000000_5.snap`）和它下级 catalog 的文件夹（`users/orders/`）
并排放着。这个字符集在 Redis 键和对象路径里都不需要转义，所以名字在两处都原样
使用。Sample 的 indicator 遵循同样的规则。

各段是什么意思由应用决定。常见的布局是 `租户/实体/字段`，比如 `acme/c42/orders`、
`_common/c42/profile`，它把一个实体拆到多个 catalog 里，各自独立地写入、做快照、
算派生值。`a` 和 `a/b` 之间没有任何关系。

### 字段路径

- 以 `/` 开头，不以 `/` 结尾；单独一个 `/` 表示整份文档。
- 每一段是 `[a-zA-Z_$][a-zA-Z0-9_$.-]*`：先是字母、`_` 或 `$`，然后是字母、数字、
  `_`、`$`、`.` 和 `-`。
- `/` 是唯一的分隔符。`/a.b` 是名为 `a.b` 的成员；`/a/b` 是成员 `a` 的成员 `b`。
  它们是两个不同的位置，和 JSON Pointer（RFC 6901）里一样。
- 没有哪一段以数字开头：路径从不指向数组的元素，而 `/items/0` 读起来却像是在
  指向数组元素。
- 最多 512 字节。

### 对象路径

```
{catalog}/{uuid}.dat          # 一个 delta
{catalog}/{stopTsSeq}.snap    # 一个快照
```

不做任何哈希或编码，所以可以按 catalog 浏览 bucket。每个条目记下完整的 URI
`provider://bucket/path`，读取时取的是这个 URI，而不是推算出来的路径：一个
catalog 的 body 可以分布在多个 bucket 和 provider 上。

**分片，在写入要求时才有。** 对象存储按键的顺序给 bucket 分区，OSS 对单个分区上
每秒超过 2,000 个请求的建议，是在键的最前面加一小段哈希。写入时设置
`WriteRequest.Shard` 就能得到它：取其 MD5 的前四位十六进制，加上 `~`，放在路径
前面。

```
WriteRequest{Catalog: "acme/c42/orders", Shard: "c42", ...}

e853~/acme/c42/orders/{uuid}.dat          # md5("c42") 以 e853 开头
e853~/acme/c42/orders/{stopTsSeq}.snap    # 截止于那次写入的快照
```

- catalog 仍然是 `acme/c42/orders`：它的名字、它的 Redis 键以及每个以它为参数的
  调用都不变。只有写入方设置分片；快照存放在它截止处那次写入的前缀下，所以读取方
  什么都不用知道。
- `~` 用来区分分片和 catalog：`2024` 和 `cafe` 也可以是 catalog 的一段，而
  catalog 的任何一段都不含 `~`。
- 一个 catalog 的每次写入都应给同一个分片（比如公司代码），否则它的对象会落到
  好几个前缀下面。读取和 `Collect` 不在乎，因为它们按记录下来的 URI 走，但那样
  就不能再按 catalog 浏览 bucket 了。
- 不设分片时一切不变；每秒只有几个请求时，它带不来任何好处。

### Redis 键

```
lake3:d:{catalog}    ZSet    delta 日志
  score  = timestamp + seqid/1e6    （1700000000.000123 就是 tsSeq 1700000000_123）
  member = uri                      （delta 的对象，别无其他）
  再次 notify 的 handle 带的是同一个 uri：在日志里找到它，就知道这是一次重试，
  两次 notify 也因此是同一次写入。

lake3:s:{catalog}    ZSet    为这个 catalog 保存过的每一个快照
  score  = 快照截止处那个 delta 的 score
  member = uri                      （快照的对象，别无其他）
  score 最高的是当前快照。其余的一直留到 Collect。

lake3:seq:{catalog}  String  tsSeq 分配器：最后签发的那一个（TTL 7 天）
  每次分配都以它、当前快照的截止点和最新的 delta 为下限，所以即使 Redis 的时钟
  回拨，也不会把同一个 tsSeq 签发两次，或签发出排在快照之下的 tsSeq。
  DeleteCatalog 不删它。

lake3:l:{catalog}    String  快照保存锁（TTL 1 分钟）
  读取在保存快照之前用 SET NX 设置它，保存结束时删除；保存失败则留到过期。
  它只是为了不让多个进程上传同一份快照：没有它，结果也一样。DeleteCatalog
  不删它。

lake3:m:{indicator}  Hash    派生值缓存：field = JSON 形式的 key
  value   = {"v": version, "d": data}
  version = 每个输入的 "{catalog}@{最新 tsSeq}"，用逗号连接

lake3:providers      Hash    provider 的设置，使用 lake.Providers 时才有
  field = provider 的名字；value = {"type": …, 以及该类型需要的内容}
  由你写入，Lake 在启动时读一次。Lake 从不写它。

lake3:c:{namespace}:{path}  String  一个被缓存的对象，使用 cached.NewRedisCache 时才有
  namespace = "{provider}/{bucket}"；value = 对象的字节；TTL = 该缓存的 TTL
  位于交给缓存的那个 Redis 里，不必是索引的那个。
```

### 事件

```go
client.Use(func(catalog, event string, attrs map[string]any) {
    log.Printf("[lake] %s %s %v", catalog, event, attrs)
})
```

| 事件 | 属性 |
|------|------|
| `List` / `BatchList` / `Read` / `DeleteCatalog` | 无 |
| `WriteNotify` | `uri` |
| `RemoveDelta` | `tsSeq` |
| `Sample` | `indicator`、`key`；每个 key 一次，catalog 为空 |
| `SampleCacheError` | `indicator`、`key`、`op`、`err`：写派生值缓存失败；值仍然会返回 |
| `SnapshotError` | `stop`、`err`：异步保存失败 |
| `Collect` | `deltas`、`snaps`、`failed`：在一次 `Collect` 结束时发出，除非该 catalog 没有可下刀的快照、因而没有什么可考虑的 |

操作类事件在开始时、校验之前发出，所以处理函数能看到每一次尝试。要做链路追踪，
请给你传进来的 Redis 客户端和存储客户端加埋点；Lake 不依赖 OpenTelemetry。

### 每条路径的开销

日志在对象存储里，派生值在 Redis 里，而一个值是否失效由日志自己的版本决定。所以
服务一直在跑的那些路径不碰对象存储：

| 路径 | 开销 |
|------|------|
| 提交（`WriteNotify`） | 一次 Redis Lua 调用；对本地 Redis 的单条连接上每秒约 13,000 次（`BenchmarkNotify`） |
| 命中时的 `Sample`、任意大小的 `Batch` | 两次 Redis 往返 |
| 重算，即变更后的第一次读取 | 快照 + 它之后的 delta，然后是 loader |

- 重算是惰性的：没人读的 catalog 永远不会重算，写入时也不会重算任何东西。变更后
  的第一个读取方付这笔开销，两个进程可能各付一次。
- 快照给重算设了上限：最多获取大约 `WithSnapMinDeltas` 个 delta，绝不是整个历史。
  loader 仍然要跑过整份文档。
- 派生值的代价是 Redis 内存：`size(T) × key 数 × indicator 数`。

## 🚧 限制

这些是有意做出的取舍，直说如下：改动其中任何一条都是设计变更，不是修 bug。单个
调用的限制已在上文该调用处说明；这里列的属于整体设计。

- **索引无法从对象存储重建。** delta 的对象在路径里带着它的 catalog，在元数据里
  带着字段路径和合并类型，但不带它的 tsSeq，也不带它是否曾被提交。丢了索引，
  每个 catalog 最新快照之后那些写入的顺序就没了；快照本身则是截至其文件名中
  那个截止点的整份文档。请像对待数据库一样持久化并备份索引。
- **所有提交都经过一个 Redis 主节点。**
- **一个 catalog 是一份 JSON 文档，总是整份读取**：没有投影，没有范围读取，没有
  流式读取，快照也是整份上传。大的实体请拆成多个 catalog。
- **字段路径只能指向对象的成员。** 不能指向数组元素，也不能指向以数字开头、或者
  含有字母、数字、`_`、`$`、`.`、`-` 之外字符的键：这种情况请改写它的上一级。
- **提交时不查看对象。** `WriteNotify` 既不获取对象，也不检查它是否存在。非法、
  为空或缺失的 body 会让这个 catalog 的每次读取都失败，直到 `RemoveDelta`。写到
  一个不是对象的值下面（`/tags/x`，而 `/tags` 是数组、字符串、数字或 `null`），
  会不声不响地把那个值替换成一个对象。
- **一个 delta 是它的对象的 body 和元数据合在一起。** 这次写入写到哪里、怎么
  合并，只在元数据里，别处没有。经预签名 URL 上传的对象一定带着它；用别的方式
  放进去的对象，或者被会丢掉用户元数据的工具复制过的对象，和其他无法使用的
  delta 一样，会让它的 catalog 每次读取都失败。（OSS 和 S3 的服务端复制默认保留
  元数据；下载后重新上传则不保留。）
- **存放 delta 的 bucket 必须从未开启过版本控制。** 让一个 delta 的 body 成为
  定稿的，是上传 URL 里的 `x-oss-forbid-overwrite`，而 OSS 在版本控制处于开启或
  暂停状态的 bucket 上会忽略这个请求头：这样一来，持有 URL 的人在它过期之前可以
  再上传别的 body，写入就在提交之后变了。Lake 不查看 bucket 的设置。
- **OSS 的默认公网主机对中国内地的较新账号是关闭的。** 自 2025-03-20 起，对于
  从那天起开通 OSS 的账号以及内地地域的 bucket，OSS 会以
  `PublicEndpointForbidden` 拒绝发往 `oss-{region}.aliyuncs.com` 的上传、下载和
  删除；它要求使用绑定到 bucket 的自定义域名，而这个后端不接受自定义域名。这样
  的账号只能在 Lake 走内网主机的地方使用它（见[存储](#存储)），而且它的上传 URL
  用不了。
- **存储里的数据是可信的。** 背着 Lake 改过的快照会得出一份错误的文档而不报错，
  下一个快照也会建立在它之上。坏到不再是合法 JSON 的快照有两种结果：它后面还有
  写入要合并时，合并会把它整个检查一遍，读取失败，错误里写明是写入之前的文档
  不合法；它后面没有写入时，它原样返回，不检查。索引也是可信的（已知并接受）：对
  Lake 之外写进 ZSet 的记录，只检查 member 是不是 URI，不检查 score 是不是合法的
  tsSeq。
- **没有跨 catalog 的事务，没有条件写入。** 顺序就是 notify 的顺序，以 Redis
  时钟的秒为单位：tsSeq 说的是写入何时被提交，不是它的 body 何时产生。
- **一个派生值的各个输入不是同一时刻的一致切面。** 每个 catalog 是原子地观察到
  的，但这一组不是：基于两个 catalog 的派生值，可能把相隔几毫秒的两个状态组合
  在一起。记录下来的版本是精确的，所以只要其中任何一个变了，下次调用就会重算。
- **没有认证和授权，没有上传大小限制，没有加密或压缩。** 这些各自属于 Lake 前面
  的那一层，或者属于对象存储。
- **没有后台修复。** 失败的快照保存，要等它留下的锁在一分钟后过期，才由之后的
  读取重试；从未 notify 的上传会一直留在 bucket 里。
- **目录缓存没有大小上限**，只有每个 catalog 的窗口和你自己调用的 `Sweep`。
- **对象路径只有在写入要求时才带哈希。** 否则一个 catalog 的所有对象都以它的
  名字作为键前缀。请求速率需要哈希前缀时，请设置 `WriteRequest.Shard`：见
  [对象路径](#对象路径)。

## 🧪 测试

```bash
go test -count=1 -race ./...
```

集成测试需要一个位于 `127.0.0.1:6379` 的 Redis
（`docker run --rm -d -p 6379:6379 redis:7-alpine`），或者用
`LAKE_TEST_REDIS_ADDR=host:port` 指定；没有就跳过。它们使用自己的键前缀，只删除
自己的键，所以放在存有其他数据的 Redis 上也是安全的。唯一的例外需要主动开启：
设置 `LAKE_TEST_SCRIPT_FLUSH=1` 时，有一个测试会发出针对整个服务器的
`SCRIPT FLUSH`。

除非你指给它一个，否则没有测试会访问真实的对象存储。下面这个测试经预签名 URL
上传，再把对象连同元数据读回来，这正是 delta 所依赖的；它在 `lake-selftest/` 下
写一个对象，然后删除它：

```bash
LAKE_TEST_OSS_REGION=cn-hangzhou LAKE_TEST_OSS_BUCKET=my-bucket \
LAKE_TEST_OSS_ACCESS_KEY=... LAKE_TEST_OSS_SECRET_KEY=... \
go test ./storage/oss -run RealBucket -v
```

## 🔄 从 v2 迁移

v3 与 v2 不兼容，API 和存储的数据都不兼容：清空后重新灌入。

- **模块路径** `…/lake/v2` → `…/lake/v3`。
- **构造**：`NewLake(metaUrl, opts)` 和 Redis 里的 `lake.setting` →
  `New(rdb, resolve, opts)`。Redis 里的设置现在是可选的，并且只放 provider：见
  `lake.Providers`。
- **写入**：`Write(body)` → `NewWriteHandle`、你自己的 PUT、`WriteNotify`。
  `WriteRequest` 增加了 `Provider` 和 `Bucket`。
- **已移除**：RFC 6902、`WriteRequest.Meta`、File API、`AllSnaps`（改用
  `IterateSnaps`）、`MotionSample`（改用 `NewSampler`）、`ClearHistory`（改用
  `Collect`）。

## 📄 许可证与链接

MIT，见 [LICENSE](LICENSE)。
[GitHub](https://github.com/hkloudou/lake) ·
[Issues](https://github.com/hkloudou/lake/issues) ·
[v2 分支](https://github.com/hkloudou/lake/tree/v2)
