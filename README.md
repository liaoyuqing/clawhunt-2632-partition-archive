# 会员空间平台 · 原始事件保留期与过期分区归档清理

> 工单 **S3-TRK-012 / 2632**。默认保留 **13 个月**，每月 1 日执行；过期月分区
> **DETACH → 导出 gzip CSV → 校验行数一致 → DROP**；任一步失败立即停止、把分区挂回并告警；
> dry-run 只输出待处理清单，不改动任何分区。

本仓库是一个可直接运行的运维任务，不是示例代码：包含清理编排、归档导出（本地/S3）、
dry-run、审计与告警、systemd/cron 部署样例，以及在本机 PostgreSQL 16 上实跑的自动化测试。

## 1. 交付范围

| 要求 | 交付物 |
| --- | --- |
| 每月清理任务 | `python -m trk_archive run` + `ops/trk-archive.timer` / `ops/trk-archive.cron` |
| 归档导出（可关闭） | `src/trk_archive/archive.py`，本地目录或 S3，`TRK_ARCHIVE_ENABLED=false` 可关闭 |
| 保留 13 个月（可调） | `TRK_RAW_RETENTION_MONTHS`，默认 13 |
| 先确认再 DROP | 归档行数必须等于表行数，否则不 DROP 并回挂分区 |
| 失败告警 | JSONL 告警 + stderr `[ALERT]` + 可选 webhook |
| dry-run 清单 | `run --dry-run [--output json]`，无 DDL、无导出 |
| 自动化测试 | `tests/` 共 13 条，覆盖 3 条 AC 与配置/存储边界 |

## 2. 行为契约

### 2.1 过期判定（整月粒度）

```text
cutoff        = now - TRK_RAW_RETENTION_MONTHS
cutoff_month  = 该 cutoff 所在月的 1 日 00:00
分区过期      ⟺ range_end <= cutoff_month
```

以 `now=2026-12-07T09:30:00Z`、13 个月为例：`cutoff=2025-11-07`，`cutoff_month=2025-11-01`。

| 分区 | 范围 | 结果 |
| --- | --- | --- |
| `trk_raw_events_y2025m10` | 2025-10-01 .. 2025-11-01 | **过期**（14 个月前，整月早于 cutoff_month） |
| `trk_raw_events_y2025m11` | 2025-11-01 .. 2025-12-01 | 保留（13 个月前） |
| `DEFAULT` 分区 | 无日期边界 | 永不自动处理，报告中标记 skipped |

采用整月判定而不是逐行删除：分区是清理的最小单位，避免留下半满分区和逐行 DELETE 的膨胀。
因此当月 1..7 日的数据会多保留到下一次运行，这是有意的保守取舍。

### 2.2 单分区状态机

1. 任何 DDL 之前，先把本次全部候选分区写入操作日志（`event=planned`）。
2. 写审计 `detach/started`，执行 `ALTER TABLE ... DETACH PARTITION`。
3. 重新计数，必须与计划行数一致，否则中止。
4. 归档（未关闭时）：`COPY (SELECT * FROM 分区 ORDER BY occurred_at, id) TO STDOUT`
   流式写 gzip CSV；回读 CSV 计算数据行数，必须等于表行数；SHA-256 对**未压缩 CSV 字节**计算；
   本地先写 `.part` 再原子改名，S3 通过 `upload_fileobj` 上传。
5. 写审计 `archive/done`（含 key、行数、SHA-256），再写 `drop/started`，执行 `DROP TABLE`，写 `drop/done`。
6. 期间任何异常：若分区已 DETACH 则 `ATTACH PARTITION` 挂回；写 `failed` 审计；
   发 `critical` 告警；**立即停止后续分区**；本次运行状态为 `failed`。

归档失败、行数不一致、COPY 失败都发生在 DROP 之前，因此不会丢数据。唯一无法回滚的窗口是
`DROP` 已成功但 `drop/done` 审计写入失败；此时操作日志仍保留了 `drop/started`，见 §12。

### 2.3 dry-run

`run --dry-run` 只读：连接数据库、加咨询锁、列出分区、按分区计数、写一条 `planned` 操作日志，
然后返回 `status=dry_run`，退出码 0。不会创建审计表、不会创建归档目录、不会 DETACH/DROP。

### 2.4 并发与审计

- 会话级 advisory lock（键 `0x54524B31`）防止两个清理进程同时跑；拿不到锁时退出码 3，发 warning。
- `trk_maintenance_log`：每个分区的 detach/archive/drop 状态与归档校验值，长期保留。
- `TRK_OP_LOG` JSONL：planned / detached / archived / archive_skipped / dropped / reattached /
  reattach_failed / failed / completed，按发生顺序追加。
- `trk_daily_summary` 汇总表不参与清理，任何路径都不删除、不更新它。

## 3. 目录结构

```text
src/trk_archive/
  config.py      环境变量、保留期与月末夹取、DSN 脱敏
  db.py          分区表 DDL、分区发现、DETACH/ATTACH/DROP、审计与咨询锁
  archive.py     COPY → gzip CSV、行数回读、SHA-256、本地/S3 存储
  alerting.py    JSONL / stderr / webhook 告警
  runner.py      过期判定、dry-run、单分区状态机、失败回挂
  cli.py         init / run 子命令与退出码
tests/           13 条 pytest（3 条 AC + 存储/配置边界）
scripts/
  seed_demo.py     写入虚构演示数据
  verify_state.py  只读检查分区、审计、汇总表与归档文件
ops/             systemd timer/service、cron、环境变量样例、cron 包装脚本
docs/
  ops-runbook.md   值班与部署手册
  checks/          本机实跑的测试与演示输出
```

## 4. 环境要求

- Python **3.11+**（本机 3.11.9 实测）。
- PostgreSQL **16**（本机 16.16 实测；只用到 12+ 的声明式分区、`COPY`、咨询锁，15/16 均可）。
- Python 包：`psycopg[binary]>=3.1`；S3 后端需要 `boto3>=1.26`；测试需要 `pytest>=8`。
- 数据库账号需要：目标表/分区 DDL 权限、`COPY ... TO STDOUT`、读写审计与汇总表。

## 5. 快速开始（从零跑通）

以下命令在仓库根目录执行。示例使用本地数据库 `clawhunt2632_demo`，口令走 `.pgpass` 或
`PGPASSWORD`，不写进命令历史。

### 5.1 建库

```bash
createdb -h localhost -p 5432 -U postgres clawhunt2632_demo
# 没有 createdb 时，用任意 SQL 客户端执行：CREATE DATABASE clawhunt2632_demo;
```

### 5.2 安装

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
pip install -e ".[dev,s3]"
```

离线环境可先 `pip install -r requirements-dev.txt`，再 `pip install -e . --no-deps`。

### 5.3 配置环境变量

PowerShell：

```powershell
$env:TRK_DSN = "postgresql://postgres@localhost:5432/clawhunt2632_demo"
$env:TRK_ARCHIVE_DIR = "demo-archive"
$env:TRK_OP_LOG = "demo-logs/ops.jsonl"
$env:TRK_ALERT_LOG = "demo-logs/alerts.jsonl"
```

bash：

```bash
export TRK_DSN="postgresql://postgres@localhost:5432/clawhunt2632_demo"
export TRK_ARCHIVE_DIR="demo-archive"
export TRK_OP_LOG="demo-logs/ops.jsonl"
export TRK_ALERT_LOG="demo-logs/alerts.jsonl"
```

### 5.4 建表、写演示数据

```bash
python -m trk_archive init --months-back 16 --months-ahead 1 --now 2026-12-07T00:00:00Z
python scripts/seed_demo.py
```

`init` 创建父表、汇总表、审计表与指定范围的月分区（均可重复执行）；正式 `run` 还会再次确保审计表存在。
`seed_demo.py` 写入 2025-10（5 行）、2025-11（3 行）、2026-11（2 行）与两条汇总，全部为虚构数据。

### 5.5 dry-run（先看清单）

```bash
python -m trk_archive run --dry-run --now 2026-12-07T09:30:00Z
```

预期只列出 2025-08/09/10 三个候选，且明确写出不会 detach/export/drop。

### 5.6 正式执行

```bash
python -m trk_archive run --now 2026-12-07T09:30:00Z
```

预期：2025-10 被归档（5 行）并 DROP；2025-11 与 2026-11 原样保留；汇总表两条仍在。
2025-08/09 是空分区，也会生成仅含表头的 CSV 后 DROP。

### 5.7 只读核对

```bash
python scripts/verify_state.py --table trk_raw_events
```

输出当前挂载分区及行数、审计记录、汇总表、归档文件行数与 SHA-256。
完整实测输出见 `docs/checks/demo.log`。

## 6. 命令行

```text
python -m trk_archive init [--now ISO] [--months-back 24] [--months-ahead 2]
python -m trk_archive run  [--dry-run] [--now ISO] [--retention-months N]
                           [--no-archive] [--archive-backend local|s3]
                           [--output text|json]
```

| 选项/退出码 | 说明 |
| --- | --- |
| `--now` | 冻结“当前时间”，用于测试、演练和补跑；缺省取系统 UTC 时间 |
| `--retention-months` | 覆盖保留月数，必须 ≥ 1 |
| `--no-archive` | 等价于 `TRK_ARCHIVE_ENABLED=false`，只 DROP 不导出 |
| `--output json` | 输出完整计划/结果，便于工单系统和监控采集 |
| 0 | 成功或 dry-run |
| 1 | 清理失败（已回挂/已告警） |
| 2 | 配置错误（缺少 DSN、参数非法、S3 桶未配置等） |
| 3 | 咨询锁被占用，本次未执行 |

## 7. 配置项

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `TRK_DSN` | 必填 | PostgreSQL 连接串；建议用 `.pgpass`/服务文件，不要把口令写进仓库 |
| `TRK_RAW_RETENTION_MONTHS` | `13` | 保留月数，≥1 |
| `TRK_NOW` | 当前时间 | ISO-8601；冻结时钟，测试与演练用 |
| `TRK_ARCHIVE_ENABLED` | `true` | 是否导出归档；关闭后只 DROP，并记录 `archive_skipped` |
| `TRK_ARCHIVE_BACKEND` | `local` | `local` 或 `s3` |
| `TRK_ARCHIVE_DIR` | `archive` | local 后端根目录 |
| `TRK_S3_BUCKET` | 空 | s3 后端必填 |
| `TRK_S3_PREFIX` | `trk-raw-events/` | S3 key 前缀 |
| `TRK_S3_REGION` | 空 | AWS 区域 |
| `TRK_S3_ENDPOINT` | 空 | 兼容 S3 的对象存储端点 |
| `TRK_OP_LOG` | `logs/trk-archive-ops.jsonl` | 操作日志 |
| `TRK_ALERT_LOG` | `logs/trk-archive-alerts.jsonl` | 告警日志 |
| `TRK_ALERT_WEBHOOK` | 空 | 可选 POST webhook（5 秒超时） |
| `TRK_LOCK_TIMEOUT_SECONDS` | `5` | 咨询锁等待秒数 |
| `TRK_TABLE` | `trk_raw_events` | 分区父表名（字母/数字/下划线） |

## 8. 归档布局与校验

- 本地：`<TRK_ARCHIVE_DIR>/<table>/dt=YYYY-MM/<partition>.csv.gz`
- S3：`<TRK_S3_PREFIX><table>/dt=YYYY-MM/<partition>.csv.gz`
- 内容：表全部列，按 `occurred_at, id` 排序；CSV 带表头；UTF-8；gzip `mtime=0`（同样输入字节稳定）。
- 校验：`rows` = CSV 数据行数 = DETACH 后表行数；`sha256` = 未压缩 CSV 字节的 SHA-256；
  S3 对象附带 `ContentType=text/csv`、`ContentEncoding=gzip`、`Metadata.rows`、`Metadata.sha256`。
- 本地写入先落 `.part` 再原子改名，避免半截文件被当成归档。
- 空分区也会生成仅含表头的 gzip CSV，保证“每个被 DROP 的分区都有对应归档”。
- 关闭归档时不会产生空目录或对象，审计中只有 detach/drop。

## 9. 测试

测试需要一个**可清空的独立数据库**。`conftest.py` 会用 `TRK_TEST_DSN` 连接，
自动创建数据库（若不存在），每条用例前 `DROP SCHEMA public CASCADE; CREATE SCHEMA public`。
不要指向生产库。

```bash
export TRK_TEST_DSN="postgresql://postgres@localhost:5432/clawhunt2632_test"
python -m pytest -v
```

本机实测：**13 passed in 12.31s**（完整输出见 `docs/checks/pytest.log`）。

| 测试 | 覆盖 |
| --- | --- |
| `test_fourteen_month_old_partition_is_archived_and_dropped` | **AC1**：冻结 2026-12-07，2025-10 为 14 个月前，归档+DROP；更老也清；2025-11/2026-11 与汇总表保留；CSV 行数/表头/SHA 一致；审计完整 |
| `test_default_partition_is_never_dropped` | DEFAULT 分区永不被自动删除 |
| `test_archive_write_failure_keeps_partition_and_alerts` | **AC2**：导出真实失败 → 退出码 1、`[ALERT]`、critical 告警、分区已 ATTACH 且行数不变、无 drop/done |
| `test_archive_row_count_mismatch_blocks_drop` | **AC2 补充**：归档行数不符时阻止 DROP |
| `test_archive_backend_setup_failure_alerts_and_keeps_partition` | **AC2 补充**：归档后端初始化失败（如缺 boto3）在任何 DETACH 之前告警并退出，分区不动 |
| `test_dry_run_only_lists_partitions_and_changes_nothing` | **AC3**：dry-run 只列清单；无 DDL/归档/审计表/告警 |
| `test_s3_store_uploads_verified_gzip` | S3 假客户端：键、gzip、行数、元数据 |
| `test_archive_can_be_disabled` | 关闭归档时只 DROP、无导出目录 |
| `test_retention.py` 5 条 | 默认 13、开关、非法值、月末夹取、整月边界 |

### AC 对照

| AC | 实现 | 自动化证据 |
| --- | --- | --- |
| 1. 14 个月前分区被归档删除（冻结时间） | `runner._expired` + 状态机 | `tests/test_ac1_frozen_time.py` |
| 2. 归档失败不 DROP 且告警 | 归档→行数校验→DROP 顺序；异常 ATTACH 回挂 + critical | `tests/test_ac2_archive_failure.py` |
| 3. dry-run 只输出清单不改分区 | `run_cleanup` 在 DDL 前返回 | `tests/test_ac3_dry_run.py` |

## 10. 运维部署

生产建议（二选一，不要同时启用）：

- systemd：`ops/trk-archive.service` + `ops/trk-archive.timer`（每月 1 日 03:10，`Persistent=true`）。
- cron：`ops/trk-archive.cron` 调 `ops/run-monthly.sh`（从 `/etc/trk-archive.env` 读环境）。

环境文件 `/etc/trk-archive.env` 参考 `ops/trk-archive.env.example`，权限 `0600`，属主为运行账号。
部署后先跑一次 `--dry-run` 核对候选清单，再等定时器或手工执行正式 run。
告警处置、补跑、回挂与恢复步骤见 `docs/ops-runbook.md`。

## 11. 失败与恢复

- 失败会自动把已 DETACH 的分区 `ATTACH` 回来，行数不变；先看告警的 `phase` 与 `partition`，修复后直接重跑。
- 若进程在 DETACH 后、归档前被杀：分区处于 detached 状态（表数据仍在），连接关闭会释放咨询锁；
  手工 `ALTER TABLE trk_raw_events ATTACH PARTITION <分区> FOR VALUES FROM (...) TO (...);` 即可恢复挂载。
- 重跑会重新导出并覆盖同名归档 key；上一次失败可能留下未被引用的对象，用桶生命周期规则清理。
- 行数不一致通常意味着 DETACH 期间仍有写入或触发器；先确认没有写入路径，再重跑。
- 详细步骤（含 SQL 模板与告警字段）见 `docs/ops-runbook.md`。

## 12. 已知边界与风险

1. **整月粒度**：不会删除“半个月”数据；cutoff 所在月整月保留，最多多留 1 个月。
2. **DEFAULT 分区不自动处理**：出现 DEFAULT 分区通常说明新月份分区没提前建，需先补分区再迁移数据。
3. **不自动建未来分区**：由 `init` 或外部调度负责；分区缺失时新数据会落到 DEFAULT（若有）或写入失败。
4. **COPY ... ORDER BY** 需要排序空间，超大分区会拉长 DETACH 窗口并增加临时磁盘；排序是为了让同样数据产生稳定 SHA-256。
5. **DROP 后审计写入失败**：极小窗口内分区已删但 `drop/done` 缺失；操作日志的 `drop/started` 仍可追溯。
6. **S3 上传后未下载回读**：行数与 SHA 在本地流式计算并写入对象元数据；生产建议开启 bucket versioning，并用生命周期策略管理归档。
7. **单表/单库**：一次只处理 `TRK_TABLE` 一张父表；多表需要多次调用。
8. **告警 webhook 不重试**：JSONL 告警日志是权威记录，webhook 只是通知。
9. **测试依赖外部 PostgreSQL**：仓库不内置数据库；CI 需提供 PG 16 服务并设置 `TRK_TEST_DSN`。
10. **DDL 锁**：DETACH/DROP 会短暂持有父表/分区锁；建议在低峰执行（默认 03:10）。
11. **事件表未加软删除字段**：原始埋点是追加型事实表，本实现未加 `created_by/updated_at/deleted_at`；若 S2-INFRA 要求统一业务字段，用 Alembic 迁移加列即可，`COPY (SELECT * ...)` 会自动带上新列。
12. **未引入 FastAPI/SQLAlchemy**：这是一次性运维任务而非 HTTP 服务，直接用 psycopg 3 + 幂等 DDL；若团队要求所有 DDL 走 Alembic，可把 `db.py` 的建表/分区语句搬进迁移，CLI 保持不动。

## 13. 安全与数据

- 仓库不含任何 DSN、口令、token、桶名或真实数据；配置只从环境变量读取。
- 测试与演示数据全部由固定 UUID 和 `{"synthetic": true}` 构造。
- 日志只记录分区名、行数、key、SHA-256 和错误摘要，不记录事件 payload。
- 告警与操作日志按运维要求设置保留期；归档桶禁止公共读，运行账号只授予目标前缀的 PutObject/GetObject。
- `TRK_NOW` 只用于测试/演练，生产不要设置。

## 14. 与统一技术栈 / S2-INFRA 的对接点

- **PostgreSQL**：S2-INFRA 提供 16.x 实例与账号；本任务需要 `trk_raw_events` 父表（RANGE(occurred_at) 月分区）、
  `trk_daily_summary`、`trk_maintenance_log` 与目标库的 DDL/COPY 权限。
- **对象存储**：提供 bucket、区域/endpoint、最小权限账号（目标前缀 PutObject/GetObject）与生命周期策略；
  本任务只写对象，不删除对象。
- **告警**：提供 webhook（可选）；没有 webhook 时以告警 JSONL 与 stderr 为准。
- **CI/CD**：在流水线中提供 PG 16 服务与一次性测试库，设置 `TRK_TEST_DSN` 后执行 `pytest`；
  部署时注入 `/etc/trk-archive.env`，不要提交真实值。
- **分区供给**：S2-INFRA 的迁移/定时 DDL 负责提前建未来 2 个月分区；本任务只清理，不自动建分区。
- **第三方 SDK 边界**：唯一可选 SDK 是 boto3，只向配置的 S3 endpoint 上传归档，无遥测、无境外默认端点；
  不需要 S3 时用 local 后端或 `TRK_ARCHIVE_ENABLED=false`，不安装 boto3 也能运行。

## 15. 实测记录

- 测试：`docs/checks/pytest.log`（13 passed；`compileall` exit 0）
- 演示：`docs/checks/demo.log`（init 18 个分区 → seed → dry-run → run → verify）
- 评审说明：`docs/ops-runbook.md`
