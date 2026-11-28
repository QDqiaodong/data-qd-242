# data-qd-242 · 可溢写左连接算子

`left_join(left, right, build_rows=..., partitions=..., scratch=...)` 是上下文管理器，
接收两股一次性 `(键, 文本)` 行流。右侧不超过指定的非空键行数时用内存哈希表；
超过则写临时 SQLite 索引（逻辑桶按键取模），按真实键探测以排除桶碰撞。
输出 `(键, 左值, 右值或 None)`：保留左侧顺序、多条右记录按原顺序返回；
空键不匹配，不丢弃未命中的左行。提前停止也关闭迭代器并清理临时文件。

Python 3.9+，仅标准库。键为有符号 64 位整数或 None；预算限制 Python 构建表行数，
不是 SQLite 页缓存或总字节上限。右流先读完，左流按需消费，不提供并行或全连接。
样例为自制行，使用临时目录。

```sh
python3 -m unittest -v
python3 demo.py
```

切换预算会改变执行路径，输出都包含两条键 2 的匹配及两个未命中项。

## 事件时间全外连接

`window_full_join(events, *, distance, state_rows=64, spill=True, scratch=None)`
同样是上下文管理器，返回按需拉取的结果迭代器。事件流是两侧交错的
`("row", side, key, ts, text)`、`("watermark", side, ts)` 和
`("end", side)`；输出为 `(left, right)`，其中行记录是
`(该侧到达编号, key, ts, text)`，缺失侧为 `None`。

非空且相等的键、时间差绝对值不超过 `distance` 的行按多对多输出全部配对；
没有任何真实配对的行在对侧水位严格大于 `ts + distance`（或对侧结束）时输出
一次缺失。空键到达即输出缺失。结算时水位承诺已排除尚未到达且可能配对的行，
因此每个配对只在首个端点结算时输出一次，另一端只保留 `matched` 标记，不保存
配对台账。

`state_rows` 限制两侧合计驻留内存的待结算行数。`spill=False` 且新待结算行会
超出预算时抛出 `BufferError`；`spill=True` 时把溢出状态写入 `scratch` 下的
私有临时 SQLite 目录/文件，`scratch=None` 使用系统临时目录。结果逐条流式返回，
提前退出或失败都会关闭迭代器并清理本次临时文件。

## 跨查询临时盘资源池

`ScratchPool(primary, overflow, *, primary_slots, overflow_slots, priority_reserved, pages_per_slot)`
把调用方提供的两个现有目录（`"primary"` 主盘、`"overflow"` 备用盘，必须不同且互不包含）
划分为固定数量的槽，供同一进程、同一线程内交错运行的查询共享。主盘槽中末尾
`priority_reserved` 个为应急保留槽，其余为普通槽；备用盘全是普通槽。槽数各为 0–64，
`pages_per_slot` 为 8–65536 个 4096 字节主库页；整数参数不接受布尔值。

用 `pool.request(kind, *, locations=("primary", "overflow"))` 创建请求，把请求对象直接
传给两个算子的 `scratch=` 参数即可接入池；不传请求时算子行为完全不变。请求只是可复用的
策略，本身不占槽，可交给多个独立调用；只有算子真的要建立磁盘临时库时才占槽，并在所选
目录下开私有工作区，纯内存查询不碰池、也不会清退别人。`locations` 必须非空、不重复，
按给定顺序优先选位。三种类别：

- `"regular"`：只用普通槽，不会被清退。
- `"trial"`：允许位置上有空普通槽时与 regular 一样；没有空普通槽时，若允许主盘，
  可借用空的保留槽。只有实际借到保留槽的试跑才可被清退。
- `"priority"`：可用普通或保留槽。主盘能直接接纳时不清退任何人；主盘已满且有借用者时，
  备用盘允许且有空槽则直接去备用盘保住试跑，否则收回一个主盘借用槽（清退该试跑），
  把应急任务留在主盘。不会清退非借用者，一次最多清退一个。没有任何合法位置时立即抛
  `ScratchUnavailable`，不等待其他查询结束。

每个受管槽通过 `PRAGMA max_page_count` 限制 SQLite 主库实际使用的页数（含索引和空闲页）；
回滚日志等附属文件不计入页预算，池也不声称控制整个文件系统用量。主库写满页限时该查询以
`sqlite3.Error` 失败，不会突破页限、另开槽或改走未授权位置。

应急查询接手借用槽时，池先关闭旧查询的磁盘连接并移除其私有工作区，再用该槽开新库。
被清退的查询已交付的行仍然有效，但在其上下文内再次取结果会抛 `ScratchRevoked`，不会
继续出行、再读上游或假装迭代完；旧上下文随后退出也不会误还已交接的槽。正常迭代完、
提前退出、打开临时库失败或运行中出错都会归还清理完整的槽；清理不完整的槽标记为损坏，
不再分配（不做在线修复）。应急任务接手后写盘失败的，被清退的试跑不会复活。

池只协调本进程本线程内交错的查询，不从上游回调重入，不认领目录内已有文件，不管其他
进程的空间，也不处理断电或重启。`pool.occupancy()` 返回各位置槽数快照，便于部署方核对。

```python
from hashjoin import ScratchPool, ScratchRevoked, left_join

pool = ScratchPool("/fastdisk", "/slowdisk", primary_slots=2, overflow_slots=1,
                   priority_reserved=1, pages_per_slot=1024)
trial = pool.request("trial", locations=("primary",))
emergency = pool.request("priority")  # 默认允许两个位置

with left_join(left_rows, right_rows, build_rows=1000, scratch=trial) as rows:
    for row in rows:
        ...  # 若应急任务收回了借用槽，此处会抛出 ScratchRevoked
```

## 分块行制品 rowpack

`rowpack.py` 用标准库把一次性、按键有序的 `(key, text)` 行流固化为可独立读取的
分块制品，适合小范围消费者只下载所需块的场景。键是有符号 64 位整数或 `None`
（布尔不算整数），`None` 键排在数字键之前，数字键非降序；文本是至多 1024 字节的
UTF-8。重复键不合并，顺序与内容原样保留。

### 生产：`write_pack(rows, sink, *, payload_limit=65536) -> bytes`

只读一遍 `rows`，写入调用方提供的空二进制流 `sink`（不接管关闭），返回独立保存的
UTF-8 JSON 目录字节。生成端只缓存当前块，不攒整批输入；超限、乱序或无效行抛
`ValueError`，上游异常原样传播，失败时不会返回可交付目录。上限：200,000 行、
4096 块；`payload_limit` 为 2048–65536。

文件由连续非空块组成，每块是 40 字节头（魔数 `RPK1`、4 字节大端块体长度、32 字节
块体 SHA-256）加块体。块体是完整行编码的拼接：1 字节键标记（`0` 为 `None`，
`1` 加 8 字节大端有符号键）、2 字节大端文本长度、UTF-8 文本字节。仅当放下下一整行
会超出 `payload_limit` 时才另起一块，重复键可以横跨块。目录按文件顺序描述每个块的
`offset / payload_bytes / rows / nulls / min_key / max_key / sha256`，整体不超过
1 MiB；空输入对应空文件与空数组。

### 读取：`read_rows(source, catalog, *, low=None, high=None, include_null=False, catalog_sha256=None, read_budget, retain_bytes)`

返回可 `close()` 的单次迭代器，输出仍是普通的一次性 `(key, text)` 行流，保持文件
次序与重复项；不接管来源流的关闭。`low/high` 为含端点的数字区间，`None` 表示该端
无界，空键只由 `include_null` 控制；整型参数与数字边界不接受布尔值，两端反序抛
`ValueError`，格式或内容不符抛 `PackIntegrityError`。

- **可信目录**：给出与目录原始字节吻合的 `catalog_sha256` 后，才允许按目录的范围
  字段跳过与请求不相交的块（连块头都不读）；摘要不符直接拒绝，不自动降级。
- **无可信证据**：所有走到的块都要读并核实，范围条件只在解码后过滤，损坏不能被
  过滤掩盖。两种情况下，实际读取的块都要核实块头、哈希、行编码、键次序以及目录
  描述的行数和键范围。
- **整文件证据**：通过 `seek/tell`（不计入读取预算）做长度检查，截断或尾随字节
  即使尾块不需要读也会被拒绝，空文件情形同样校验。
- **读取预算** `read_budget`（0–2³⁰）：计入源上实际读取的全部字节，含块头和重读；
  定位和目录字节不计。耗尽即抛 `ReadBudgetExceeded`，不会变成正常结束，也不会先读
  再报错。
- **驻留预算** `retain_bytes`（0–65536）：按原行编码大小限制为以后交付而保留的行；
  目录、偏移信息和当前一条正在解析/返回的行不计。命中行放不下时，可从已核实、不变
  的来源重新取数，重读同样计费。保证上限：每个须核实的块付一遍头和块体；仅命中行
  编码合计超驻留额度的块，再多付一遍块体（不付头）。一个块在交付首条行之前完成
  全部核实并确认能交付其余命中行，否则该块一行不出。

```python
import hashlib
import io
from rowpack import read_rows, write_pack

sink = io.BytesIO()
catalog = write_pack(iter(rows), sink, payload_limit=2048)
trusted = hashlib.sha256(catalog).hexdigest()  # 经独立可信渠道留存

with read_rows(io.BytesIO(sink.getvalue()), catalog, low=10, high=20,
               catalog_sha256=trusted,
               read_budget=65536, retain_bytes=1024) as chosen:
    for key, text in chosen:
        ...
```

读取迭代器本身就是 `(key, text)` 一次性流，可以直接作为 `hashjoin.left_join` 的
右输入，无需修改任何现有算子。

## 分片分值的全局精确排名与明细展开

`ranked_query.py` 的 `ranked_enrich(shards, details, *, k, scan_limit, point_limit)`
是上下文管理器，进入时返回 `(winners, rows)`。`shards` 是至多 16 个
`(size, cursor, point)`：每片 `size` 条 `(key, score)` 记录按分值降序从一次性
游标拉出（片内键不重复，分数 1 至 10⁶，键是有符号 64 位整数），各片合计不超过
200,000 条；`point` 可填 `None`，否则对已从游标发现的键查该片同一快照上的分值
（不推进游标，同片同键至多查一次）。总分是同键在所有分片上的分值之和，缺席计零。

`winners` 是已证明精确的 `(key, total_score)` 元组序列：按总分降序、同分按键升序，
最多 `k` 个（1–32），只含正分键。交付前必须满足：每个入选键的总分完全确定；所有
分片当前分值上界之和（任何未出现键可能达到的总分上限）严格小于第 k 名总分；没有
任何部分已知的键仍可能追平或超过第 k 名。不足 k 个时必须已读完全部游标，确保没有
其他正分键。顺序额度按实际拉取计费、点查额度按 `point` 调用计费，两者在所有分片间
共享、互不抵扣；额度买不到这份证明时进入失败、抛 `ScoreBudgetExceeded`，明细服务
不会收到猜测名单。全部游标能在顺序额度内读完时必定可以完成，不依赖点查。

`rows` 是一次性迭代器，按名单次序惰性请求 `details(key)`（消费走到该键才请求，
同键一次，不预取下一键），交付 `(key, total_score, text)`；某键没有明细时交付一条
`(key, total_score, None)`，与 `left_join` 的重复命中/未命中语义一致，但不会把
候选明细预先读成右表。明细失败原样传播，已交付的行不追回。退出上下文会结束结果
迭代器并关闭当前明细迭代器（如果它有 `close`），提前退出不再访问服务；分值游标
始终归调用方，查询不会关闭它们。

```python
from ranked_query import ScoreBudgetExceeded, ranked_enrich

shards = [(len(a), iter(a), None), (len(b), iter(b), point_b)]
try:
    with ranked_enrich(shards, details, k=1, scan_limit=4, point_limit=1) as (winners, rows):
        # winners 已确定；details 在消费 rows 走到某键时才被调用
        for key, total, text in rows:
            ...
except ScoreBudgetExceeded:
    ...  # 额度不足：没有任何名单被交付，details 一次也没被调用
```

运行 `python3 demo_ranked.py` 查看：四次顺序读取如何证明键 1 是全局第一，以及
额度不够时调用方看到的 `ScoreBudgetExceeded`。

## 有额度的分组聚合交换 group_exchange

`group_exchange.py` 的
`grouped_distinct(groups, fetch, *, value_limit, summary_limit, samples=None, deliver_samples=None)`
在一次交换里完成跨来源的按键精确去重计数，返回 `{key: distinct_count}`：同一文本
跨来源只计一次，按字符串原值比较不做规范化，`None` 键单独成组（布尔不是整数键）。
空任务返回 `{}`。

每个 `(source, key, rows, distinct, summary_cost)` 组只请求一次，两种报文都是
`(key, text)` 行序列：`mode="raw"` 取全部原始行、保持源序，占 `rows` 个文本位、
不占摘要额度；`mode="distinct"` 每种文本取一行、顺序不限，占 `distinct` 个文本位
并花费 `summary_cost`（1–32）摘要单位。两项额度（0–4096 文本位、0–2048 摘要单位，
不接受布尔）按整次交换累计、互不抵扣。

整次交换在发请求前先规划：抽样单 `{(source, key): [从 1 起算严格递增的行号, ...]}`
（每组 1–8 个、不超出 `rows`）命中的组只能取原始报文，因为只有原始组保留位置关系；
其余组默认走去重报文，必要时用 0-1 背包选组切到原始报文以腾出摘要额度。只要存在
满足两项额度和抽样单的完整交换就必定完成，不追求最优利用；不存在时在**零请求、
零交付**下抛 `ExchangeBudgetExceeded`。不会为估算代价额外取组，也不会多请求后
只用一种报文。

全部报文取得并通过校验（行数、组键、不同文本数、文本为至多 1024 UTF-8 字节的
字符串；不符抛 `ValueError`，不交叉请求另一种报文核实）后，有抽样单时恰好调用
一次 `deliver_samples`，传入 `{(source, key): [(行号, text), ...]}`：严格只交
抽中位置，两个位置文本相同也分别交付，不泄露单外位置。`fetch` 失败原样传播，
不交付样本、不返回部分计数、不再请求后面的组；`deliver_samples` 自身抛异常也
原样传播、不重试。

```python
from group_exchange import ExchangeBudgetExceeded, grouped_distinct

try:
    counts = grouped_distinct(
        groups, fetch,
        value_limit=14, summary_limit=3,
        samples={("B", 7): [1, 2, 3]},
        deliver_samples=lambda payload: audit.write(payload),
    )
except ExchangeBudgetExceeded as exc:
    # 额度不足：没有任何取组请求，也没有样本交付，调用方看到的是
    # ExchangeBudgetExceeded（消息说明是文本位还是摘要额度无法满足）
    ...
```

运行 `python3 demo_group_exchange.py` 可看到本次实际请求记录与报文模式、按报文
实算的文本位/摘要计费、抽检端收到的 `(行号, text)`，以及 13/2 额度下调用方看到的
`ExchangeBudgetExceeded` 和空请求记录。演示与测试的来源数据都用现有
`rowpack.write_pack` 生成，取组回调通过 `rowpack.read_rows` 流式消费真实行。
