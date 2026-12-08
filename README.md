> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# leo_telecmd_fsm

低轨星座测控遥控帧流式状态机与序号乱序拦截引擎（Python 3.11 纯标准库实现）。

面向低轨卫星过境通信窗口的地面测控站遥控指令接入链路，将按任意字节块到达的定界文本协议帧：

```text
@CMD[seq=101,sat=LEO-07,ver=ephem-2026.12-r1,crc=a1b2c3d4] {"op":"TELEM_PING","band":"Ka"} @END
```

逐块解包、词法扫描、协议状态机组装、序号单调与防重放校验、星历策略版本核对、姿态/变轨双确认裁决，并持久化至 SQLite WAL 待上注队列；遇到残尾截断、非法字节、超深嵌套、乱序序号或过境取消时，隔离坏帧并重寻下一个同步头，保障同一过境流中后续指令继续处理。

## 目录结构

- `src/leo_telecmd_fsm/constellation_wal_db/`：SQLite WAL 过境会话、星历策略版本、卫星最高序号水位与幂等上注队列持久化
- `src/leo_telecmd_fsm/pass_window_ingress/`：过境窗口分块接入、多星会话隔离与有界读缓冲背压管理
- `src/leo_telecmd_fsm/wire_text_decoder/`：增量 UTF-8 跨块续接、流首 BOM 剔除、非法字节替换计数与原文字符偏移映射
- `src/leo_telecmd_fsm/directive_tokenizer/`：遥控定界符、键值对、注释与嵌套 JSON 载荷增量词法分析器
- `src/leo_telecmd_fsm/orbit_cmd_machine/`：预热/上注/校验/取消四态协议状态机、显式栈深度保护与错误重同步
- `src/leo_telecmd_fsm/seq_replay_shield/`：帧序号严格单调校核、CRC32 校验、星历版本比对与姿态安全边界审查
- `src/leo_telecmd_fsm/bad_frame_sink/`：乱序序号、残尾截断、非法校验码与取消半帧隔离及同步头重寻
- `src/leo_telecmd_fsm/uplink_commit_gate/`：遥测查询早吐与变轨点火完整帧双确认裁决、原子提交及乐观锁推进
- `src/leo_telecmd_fsm/coordinator.py`：端到端流式会话编排入口
- `src/leo_telecmd_fsm/cli.py`：`demo` / `bench` / `fuzz` / `serve` 命令行入口
- `src/leo_telecmd_fsm/http_api.py`：基于 `ThreadingHTTPServer` 的测控诊断与上注服务接口
- `docs/DESIGN.md`：架构分层、模块依赖与状态传播说明
- `docs/SPEC.md`：协议帧文法、错误码、CLI 与 HTTP 接口契约

## 快速开始

### 本地运行（仅依赖 Python 3.11+ 标准库）

```bash
# 运行全部单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 演示完整过境接入、早吐遥测、双确认变轨与版本切换拦截
PYTHONPATH=src python3 -m leo_telecmd_fsm.cli demo

# 吞吐、P95 时延与峰值内存基准测试
PYTHONPATH=src python3 -m leo_telecmd_fsm.cli bench --items 600

# 随机切分等价性、畸形字节与截断恢复验证
PYTHONPATH=src python3 -m leo_telecmd_fsm.cli fuzz --seed 42 --iterations 40

# 启动 HTTP 测控服务（默认监听 0.0.0.0:8000）
PYTHONPATH=src python3 -m leo_telecmd_fsm.cli serve --host 0.0.0.0 --port 8000
```

### 容器运行

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18332/healthz
curl -fsS http://127.0.0.1:18332/routes
docker compose down --remove-orphans
```

## 运行时数据目录

CLI 与服务通过 `--data-dir` 或环境变量 `DATA_DIR` 指定 SQLite WAL 数据目录；未指定时默认使用系统临时目录（`tempfile.gettempdir()/leo_telecmd_fsm`），支持源码目录以只读模式挂载运行。
