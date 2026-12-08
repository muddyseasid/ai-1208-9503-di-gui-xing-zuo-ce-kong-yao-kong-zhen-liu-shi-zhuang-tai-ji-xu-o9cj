# 架构设计（leo_telecmd_fsm）

## 1. 设计目标

低轨卫星单次过境窗口通常只有数分钟，地面测控站需通过分包链路持续注入遥控指令。接收端面临四个工程问题：

1. **任意字节切分一致性**：网络拆包可能把 UTF-8 多字节汉字、Emoji、组合变音符、转义符以及 `@CMD[` / `@END` 定界符劈断在不同分块中；无论按 1 字节、随机分块还是整包输入，最终词法切片、字符偏移、协议帧与上注结果必须完全一致。
2. **有界流式缓冲**：按会话维度的双端队列缓冲与字节配额控制，避免字符串反复拼接引起的二次时间复杂度与内存无界增长。
3. **安全分级裁决**：只读遥测查询允许早吐响应；涉及轨道机动、姿态机动与安全模式复位的指令必须等待完整帧闭合、CRC32 校验、序号严格单调检查与双签复核后才能入队。
4. **多会话隔离与星历版本传播**：过境会话开启时绑定当前活跃星历指令版本；当星历策略升级或回滚时，已绑定旧版本的未提交半帧立即失效并隔离，禁止脏提交污染新版本上注队列。

## 2. 模块分层与有向无环依赖（DAG）

项目内部按 8 个独立业务子包划分，所有跨包调用仅通过各子包的 `contracts.py`、`service.py` 或 `__init__.py` 公开接口完成：

```text
constellation_wal_db  (基础持久化层：无其他业务包依赖)
   ▲     ▲     ▲     ▲
   │     │     │     └── pass_window_ingress (过境会话路由与有界分块缓冲)
   │     │     └──────── bad_frame_sink      (坏帧隔离与同步头重寻) ──▶ orbit_cmd_machine
   │     └────────────── seq_replay_shield   (单调序号/版本/白名单) ──▶ orbit_cmd_machine
   └──────────────────── uplink_commit_gate  (早吐/双确认与原子提交) ──▶ seq_replay_shield, bad_frame_sink, orbit_cmd_machine

wire_text_decoder (增量 UTF-8 解码层：无其他业务包依赖)
   ▲
directive_tokenizer (增量词法状态机)
   ▲
orbit_cmd_machine (四态协议状态机与显式栈嵌套保护)
```

顶层 `coordinator.py` 串联上述子包，将过境字节块流经接入缓冲、UTF-8 增量解码、增量词法切分、四态协议状态机、安全校核与双路径裁决提交，并在异常或过境取消时统一沉淀到隔离槽。

## 3. 跨模块状态与版本传播路径

1. **星历版本登记**：`constellation_wal_db` 在 `ephemeris_versions` 表中维护版本记录、白名单、物理边界参数与 `catalog_revision` 乐观锁版本号。
2. **会话版本绑定**：`pass_window_ingress` 为每条过境链路分配独立 `session_id`、有界字节队列及开启时刻读取的 `bound_ephemeris_version`。
3. **增量解析与版本核验**：`wire_text_decoder -> directive_tokenizer -> orbit_cmd_machine` 仅依赖当前会话的局部状态机，不跨会话共享缓冲；`seq_replay_shield` 读取 `constellation_wal_db` 的当前活跃版本与对应卫星 `highest_committed_seq` 执行版本与单调序号双校验。
4. **原子提交与并发防覆盖**：`uplink_commit_gate` 使用 `idempotency_key` 幂等键和 `lock_revision` 条件更新推进卫星最高序号；若并发请求携带陈旧 `lock_revision`，事务拒绝写入，防止旧水位覆盖新状态。
5. **过境取消与异常恢复**：过境提前终止或会话取消时，`orbit_cmd_machine` 将未闭合半帧交由 `bad_frame_sink` 落库隔离；单帧出现语法错位、超深嵌套或校验码错误时，状态机切入重同步模式跳过坏段并定位下一个 `@CMD[` 同步头。
6. **引号丢失与畸形字节恢复**：`wire_text_decoder` 在解码时为每个输出字符记录其起始绝对字节偏移（`DecodedChunk.char_byte_starts`），非法 UTF-8 字节以 `MALFORMED_UTF8_BYTE`、EOF 残尾以 `TRUNCATED_UTF8_EOF` 携带原始字节偏移直接进入隔离槽，替换字符（U+FFFD）不再被误记为协议跳转错误。`directive_tokenizer` 在字符串态内增量匹配 `@CMD[` 同步头（标记可跨分块续接）：确认完整同步头即终止未闭合字符串（`MALFORMED_TOKEN`）并从该位置恢复词法解析，保证同行后续完整合法帧照常入队；普通字符串内容里的 `@` 与注释中的同步头文本不会触发误恢复。`orbit_cmd_machine` 据此维护帧/载荷的字节级跨度，`uplink_commit_gate` 持久化字节区间，使任意切分与整包的入队序列、`source_span` 与隔离起始字节偏移严格一致。

## 5. 性能与内存边界

- 基准对照（`cli bench`）：切分无关的字节偏移记账与同步头探测增加固定的每字符开销，吞吐不低于基准的 80%，`tracemalloc` 峰值内存不超过基准的 2 倍。
- 偏移映射仅保存与当前解码块字符等长的整数序列，随块处理即时释放，不做全流字符串缓存，避免二次拼接与内存无界增长。

## 4. 并发与只读容器兼容

- SQLite 启用 `WAL` 日志模式、`foreign_keys=ON`、`busy_timeout=5000` 与进程内线程锁协同，保证 `ThreadingHTTPServer` 多线程请求安全访问。
- 全部持久化文件默认落在 `--data-dir` 或 `DATA_DIR`（默认系统临时目录），测试均在 `tempfile.TemporaryDirectory()` 中运行，源码树全程保持只读无写入。
