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
