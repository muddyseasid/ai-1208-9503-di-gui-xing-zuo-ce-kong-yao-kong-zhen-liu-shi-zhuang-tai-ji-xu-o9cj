# 协议与接口规范（leo_telecmd_fsm）

## 1. 定界文本协议帧文法

单条遥控指令帧由帧头、JSON 载荷与帧尾定界符组成，帧间允许空白字符及 `#` / `//` 行注释：

```text
# 过境窗口注释行
@CMD[seq=<int>,sat=<sat_id>,ver=<ephem_ver>,crc=<hex8>,idem=<key>] {
  "op": "ORBIT_BURN",
  "delta_v_mps": 4.2,
  "burn_sec": 32.0,
  "thruster": "MAIN-A",
  "note": "轨道抬升🛰️",
  "auth_primary": "ops-alpha",
  "auth_secondary": "ops-beta"
} @END
```

### 1.1 头部属性说明

| 属性键 | 必填 | 类型 | 说明 |
|---|---|---|---|
| `seq` | 是 | 正整数 | 卫星维度严格单调递增帧序号 |
| `sat` | 是 | 字符串 | 目标卫星编号，如 `LEO-07` |
| `ver` | 否 | 字符串 | 指令适配的星历策略版本，默认继承会话绑定版本 |
| `crc` | 否 | 8 位十六进制 | 载荷原始字节 UTF-8 编码的 CRC32 校验码（小写或大写 hex） |
| `idem` | 否 | 字符串 | 幂等提交键；缺省时由 `sat:seq:ver:payload_sha256` 自动生成 |
| `priority` | 否 | 整数 | 调度优先级（0-9，默认 5） |

### 1.2 控制指令

- `@CANCEL`：触发当前过境会话取消；若存在尚未闭合的半帧，状态机立刻将其转为取消半帧交由隔离槽落盘。

### 1.3 指令分级与裁决规则

| 风险等级 | 允许操作码 | 早吐行为 | 提交流程 |
|---|---|---|---|
| `READ_ONLY_TELEMETRY` | `TELEM_PING`, `ORBIT_EPHEM_READ`, `THERMAL_POLL`, `POWER_STATUS` | 帧头与只读操作段完备后立即产生早吐事件 | 完整帧闭合后幂等入队 |
| `ROUTINE_CONFIG` | `TRANSPONDER_TUNE`, `BEACON_RATE_SET`, `PAYLOAD_WINDOW_CFG` | 禁止早吐 | 等待 `@END` + 单调序号 + 白名单 + 版本核验 |
| `CRITICAL_MANEUVER` | `ORBIT_BURN`, `ATTITUDE_SLEW`, `THRUSTER_ARM`, `SAFE_MODE_RESET` | 禁止早吐 | 等待 `@END` + 全量安全包络 + 双人签核（`auth_primary` 与 `auth_secondary` 互异）或二阶段确认令牌 |

## 2. 状态机与错误码

协议状态机包含四个核心运行态及错误重同步态：`WARMUP`、`UPLINK_PARSE`、`VERIFY_WAIT`、`CANCELLED`（以及内部错误恢复态 `RESYNC_SEEK`）。

| 错误码 | 触发场景 | 处理方式 |
|---|---|---|
| `BUFFER_OVERFLOW` | 单会话或全局缓冲超过字节上限 | 拒绝写入并记录背压事件 |
| `ILLEGAL_TRANSITION` | 非法状态跳转（如空态遇到 `@END` 或帧内嵌套 `@CMD[`） | 隔离坏段并重寻下一个 `@CMD[` |
| `NESTING_LIMIT` | 载荷嵌套深度超过 `max_nesting_depth` | 中断当前帧并重同步 |
| `TRUNCATED_EOF` | 流结束时存在未闭合帧头、载荷或缺失 `@END` | 隔离残尾半帧，禁止提交 |
| `CRC_MISMATCH` | 帧头 `crc` 与载荷 UTF-8 字节 CRC32 不符 | 隔离帧，不推进卫星序号 |
| `SEQ_REPLAY` | 帧序号等于已提交序号且幂等键不匹配 | 拦截并记录重放详情 |
| `SEQ_OUT_OF_ORDER` | 帧序号小于卫星最高已提交序号 | 拦截并标注滞后差值 `lag_delta` |
| `STALE_EPHEMERIS_VERSION` | 会话或帧版本与当前活跃星历版本不一致 | 拦截提交并标记会话版本陈旧 |
| `UNWHITELISTED_OPCODE` | 指令操作码不在当前策略白名单内 | 隔离帧 |
| `SAFETY_ENVELOPE_EXCEEDED` | 变轨速度增量、机动角度或点火时长超限 | 隔离帧 |
| `DUAL_CONFIRM_REQUIRED` | 高危指令缺少双签字段或签核人重复 | 暂存待确认或拦截，禁止直接入队 |
| `OPTIMISTIC_LOCK_CONFLICT` | 水位或目录写入携带陈旧 `lock_revision` / `catalog_revision` | 事务拒绝覆盖 |
| `PASS_CANCELLED_PARTIAL` | 过境取消时残留未闭合半帧 | 隔离半帧并关闭提交通道 |

## 3. CLI 子命令契约

所有子命令支持 `--data-dir PATH`，输出标准 JSON 且包含 `"ok": true/false`：

- `python3 -m leo_telecmd_fsm.cli demo [--data-dir PATH]`
- `python3 -m leo_telecmd_fsm.cli bench [--items 600] [--data-dir PATH]`
- `python3 -m leo_telecmd_fsm.cli fuzz [--seed 42] [--iterations 40] [--data-dir PATH]`
- `python3 -m leo_telecmd_fsm.cli serve [--host 0.0.0.0] [--port 8000] [--data-dir PATH]`

## 4. HTTP API 契约

- `GET /healthz`：服务存活与 SQLite WAL 可用性探针
- `GET /routes`：列出当前注册的全部路由与方法
- `POST /api/v1/passes`：创建过境测控会话，绑定当前活跃星历版本
- `POST /api/v1/passes/{session_id}/chunks`：按文本或 Base64 分块向指定会话注入遥控字节流（支持 `eof` 标记）
- `POST /api/v1/passes/{session_id}/cancel`：主动取消过境会话并隔离未完结半帧
- `GET /api/v1/satellites/{sat_id}/queue`：查询指定卫星待上注指令队列、最新水位与隔离记录
- `GET /api/v1/ephemeris/version`：查询当前活跃星历指令版本与允许操作码
- `POST /api/v1/ephemeris/version`：携带期望 `expected_catalog_revision` 发布或回滚星历指令版本
