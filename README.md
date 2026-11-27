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
