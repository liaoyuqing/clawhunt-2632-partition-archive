# 原始事件分区保留 · 运维手册

适用对象：会员空间平台 DBA / SRE / 值班工程师。
对应任务：`python -m trk_archive run`（每月 1 日 03:10，默认保留 13 个月）。
目标：在**不丢数据**的前提下，把过期月分区导出为 gzip CSV、校验行数后 DROP；失败时回挂并告警。

## 1. 部署前检查

| 检查项 | 命令/方法 | 通过标准 |
| --- | --- | --- |
| PostgreSQL 版本 | `SELECT version();` | 16.x（15+ 可用） |
| 父表已分区 | `SELECT relkind FROM pg_class WHERE relname='trk_raw_events';` | `p` |
| 未来 2 个月分区已建 | 见 §2.2 的分区清单 SQL | 至少覆盖到 next month + 1 |
| 运行账号权限 | 在目标库执行 `CREATE TABLE` / `COPY ... TO STDOUT` | 成功 |
| 归档桶可写 | `aws s3 cp /dev/null s3://<bucket>/<prefix>/.probe` | 成功且可删除 |
| 环境文件 | `stat -c '%a %U' /etc/trk-archive.env` | `600`，属主为运行账号 |
| 磁盘余量 | `df -h /var/log /opt/trk-archive` | 足够放操作/告警日志；归档不落本地（S3 后端） |
| 时钟 | `timedatectl` | NTP 同步；任务所有时间按 UTC 计算 |

> 不要用生产库跑 `pytest`。测试会 `DROP SCHEMA public CASCADE`，只允许指向 `clawhunt2632_test` 之类的独立库。

## 2. 部署

### 2.1 安装

```bash
sudo useradd --system --home /opt/trk-archive --shell /usr/sbin/nologin trk-archive
sudo mkdir -p /opt/trk-archive /var/log/trk-archive /etc
sudo chown -R trk-archive:trk-archive /opt/trk-archive /var/log/trk-archive
sudo -u trk-archive python3.11 -m venv /opt/trk-archive/venv
sudo -u trk-archive /opt/trk-archive/venv/bin/pip install -e ".[s3]"
```

把仓库放到 `/opt/trk-archive/src` 并在该目录执行上面的 `pip install -e .`；
或构建 wheel 后安装。环境文件从 `ops/trk-archive.env.example` 复制，填入真实值后：

```bash
sudo install -m 0600 -o trk-archive -g trk-archive ops/trk-archive.env.example /etc/trk-archive.env
# 编辑 /etc/trk-archive.env：TRK_DSN、TRK_S3_BUCKET、TRK_ALERT_WEBHOOK 等
```

### 2.2 初始化与分区

```bash
sudo -u trk-archive bash -c 'set -a; . /etc/trk-archive.env; set +a; \
  /opt/trk-archive/venv/bin/python -m trk_archive init --months-back 16 --months-ahead 2'
```

`init` 幂等：已存在的分区不会重复创建；它创建父表、汇总表、审计表与月分区（正式 run 也会确保审计表存在）。
每月应保证**下个月及再下个月**的分区提前存在，否则新数据可能写入 DEFAULT 或直接失败。

分区清单 SQL：

```sql
SELECT child.relname AS partition,
       pg_get_expr(child.relpartbound, child.oid) AS bound
FROM pg_inherits
JOIN pg_class parent ON parent.oid = pg_inherits.inhparent
JOIN pg_class child  ON child.oid  = pg_inherits.inhrelid
WHERE parent.relname = 'trk_raw_events'
ORDER BY 1;
```

### 2.3 启用定时任务

systemd（推荐）：

```bash
sudo cp ops/trk-archive.service ops/trk-archive.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now trk-archive.timer
systemctl list-timers trk-archive.timer
```

cron（二选一）：把 `ops/trk-archive.cron` 放到 `/etc/cron.d/trk-archive`，并安装
`ops/run-monthly.sh` 到 `/opt/trk-archive/bin/`（`chmod 0755`）。确认 cron 账号能读环境文件。

## 3. 每月执行流程

### 3.1 提前 1–2 天：dry-run 核对

```bash
sudo -u trk-archive bash -c 'set -a; . /etc/trk-archive.env; set +a; \
  /opt/trk-archive/venv/bin/python -m trk_archive run --dry-run --output json' \
  | tee /var/log/trk-archive/dry-run-$(date +%F).json
```

核对 `expired` 列表：分区名、范围、行数是否与监控/数据量预期一致；`retained` 是否包含最近 13 个月；
`skipped` 里是否出现 DEFAULT（出现即需处理，见 §5）。dry-run 不改变任何分区。

### 3.2 执行日：03:10 自动运行

- 成功：退出码 0，`completed`，审计有 archive/done 与 drop/done。
- 失败：退出码 1，告警 JSONL + stderr `[ALERT]`，已 DETACH 的分区自动 ATTACH 回来；
  处理见 §4。
- 锁占用：退出码 3，说明另一个实例在跑或上次连接未释放；确认后可重跑。

### 3.3 执行后核对

```bash
# 最近一次运行的分区处理结果
psql "$TRK_DSN" -c "SELECT phase, partition_name, rows_count, archive_rows, status, created_at
                    FROM trk_maintenance_log ORDER BY id DESC LIMIT 30;"

# 归档文件数量与对象大小（S3）
aws s3 ls "s3://$TRK_S3_BUCKET/$TRK_S3_PREFIX" --recursive --summarize | tail -5
```

同时用 `scripts/verify_state.py` 做只读核对。发现归档对象存在但审计缺失，按 §6.3 补审计/排查。

## 4. 告警响应

告警在 `TRK_ALERT_LOG`（JSONL）与 stderr 各出现一次；webhook 只做通知。字段：
`run_id, severity, phase, message, partition, detail, created_at`。

| phase | 含义 | 首要动作 |
| --- | --- | --- |
| `connect` | 连不上数据库 | 查网络/口令/库名；修复后重跑 |
| `lock` | 咨询锁被占用 | `SELECT * FROM pg_locks WHERE locktype='advisory';` 确认是否有并发实例；不要强杀未知会话 |
| `plan` | 表不存在/查询失败 | 确认 `TRK_TABLE`、迁移是否完成；修复后重跑 |
| `detach` | DETACH 失败 | 查 `pg_stat_activity` 长事务/锁等待；处理后重跑 |
| `archive` | COPY/上传/行数校验失败 | 查磁盘、S3 权限、网络；确认分区已回挂；修复后重跑 |
| `drop` | DROP 失败 | 查依赖对象/锁；分区可能仍挂载或已 detached，按 §6.1 处理 |

任何 critical 告警都意味着本次运行已停止，**不会继续处理后续分区**；修复后从同一 `--now` 重跑即可，
已成功的分区不会重复处理（已不存在）。

### 4.1 确认分区是否挂载

```sql
SELECT child.relname, pg_get_expr(child.relpartbound, child.oid) AS bound
FROM pg_inherits
JOIN pg_class parent ON parent.oid = pg_inherits.inhparent
JOIN pg_class child  ON child.oid  = pg_inherits.inhrelid
WHERE parent.relname = 'trk_raw_events'
  AND child.relname = 'trk_raw_events_y2025m10';
```

有行 = 已挂载；无行 = detached（数据仍在，父表查不到）。

## 5. 常见故障

- **DEFAULT 分区出现**：说明缺月分区，数据落到了兜底分区。先补建目标月分区，评估 DEFAULT 中该月数据后
  用 `INSERT ... SELECT` 迁移（低峰、分批），确认后再清理 DEFAULT；本任务不会自动处理 DEFAULT。
- **S3 AccessDenied**：检查实例角色/密钥、桶策略是否允许目标前缀 `PutObject`，以及 KMS 权限。
- **归档行数不一致**：DETACH 后仍有写入（触发器、复制、手工 SQL）。先找到写入源；分区已回挂，修好重跑。
- **磁盘满**：gzip CSV 默认写在系统临时目录（`tempfile`）；给 `/tmp` 或 `TMPDIR` 预留 ≥ 单分区压缩后大小。
- **COPY 很慢**：分区过大时 `ORDER BY occurred_at, id` 需要排序；可在低峰执行，或评估改为不排序（会失去稳定 SHA）。
- **审计表写入失败**：确认 `trk_maintenance_log` 存在且账号有 INSERT 权限；下一次运行会 `ensure_audit_table`。

## 6. 恢复

### 6.1 分区处于 detached（进程中断/归档失败）

```sql
ALTER TABLE trk_raw_events
  ATTACH PARTITION trk_raw_events_y2025m10
  FOR VALUES FROM ('2025-10-01') TO ('2025-11-01');
```

ATTACH 会校验现有行是否都在范围内；大分区需要扫描，放在低峰。挂回后行数应与 detach 前一致，
可用 `SELECT count(*) FROM trk_raw_events_y2025m10;` 核对。

### 6.2 分区已 DROP，需要找回数据

只能从归档恢复。先下载对象并校验：

```bash
aws s3 cp "s3://$TRK_S3_BUCKET/$TRK_S3_PREFIX/trk_raw_events/dt=2025-10/trk_raw_events_y2025m10.csv.gz" /tmp/
gzip -dc /tmp/trk_raw_events_y2025m10.csv.gz | wc -l    # 行数 = 数据行 + 1 表头
sha256sum <(gzip -dc /tmp/trk_raw_events_y2025m10.csv.gz)  # 与审计 archive_sha256 比对
```

确认后建同构表、导入、再 ATTACH（先导入再挂载，避免经过父表）：

```sql
CREATE TABLE trk_raw_events_y2025m10 (LIKE trk_raw_events INCLUDING ALL);
\copy trk_raw_events_y2025m10 FROM PROGRAM 'gzip -dc /tmp/trk_raw_events_y2025m10.csv.gz' WITH (FORMAT csv, HEADER true)
ALTER TABLE trk_raw_events ATTACH PARTITION trk_raw_events_y2025m10
  FOR VALUES FROM ('2025-10-01') TO ('2025-11-01');
```

恢复后重新执行一次 dry-run，确认该分区不再出现在过期清单（若仍过期，说明它已超出保留期，
需要业务确认是否真的恢复）。

### 6.3 归档对象存在但审计缺失

用 `verify_state.py` 和 `aws s3 ls` 对照归档 key；若确认对象完整，可人工补一条
`trk_maintenance_log` 记录（phase=archive, status=done, archive_key/rows/sha256）。
不要删除对象来“对齐”审计。

## 7. 演练建议（staging）

1. 用 `TRK_NOW=2026-12-07T09:30:00Z` 冻结时间，构造 14 个月前分区，跑 dry-run 与正式 run。
2. 把 `TRK_ARCHIVE_DIR` 指向一个普通文件，验证归档失败 → 回挂 → critical 告警 → 无 drop/done。
3. 并发起两个 run，验证第二个退出码 3 且不产生 DDL。
4. 从归档恢复一个分区，核对行数与 SHA。

## 8. 建议监控

- `trk_maintenance_log` 最近一次运行是否有 `status='failed'`。
- 父表是否存在 DEFAULT 分区（有则告警）。
- 最新分区 `range_end` 是否至少覆盖到下个月（否则告警）。
- 每次运行 `dropped` 数量、归档对象数量/总字节、运行时长。
- `trk_raw_events` 总行数与最近 13 个月行数趋势，防止误删。
- 告警日志 1 小时内 critical 数量。

## 9. 与上下游的边界

- **建分区**：本任务只清理，不自动建未来分区；由 `init`/迁移系统/定时 DDL 负责。
- **对象存储**：桶、生命周期、版本控制、KMS 由基础设施方配置；本任务只 `PutObject`。
- **告警通道**：webhook 地址由监控平台提供；本任务不重试，失败只影响通知，不影响清理。
- **汇总表**：`trk_daily_summary` 由上游汇总任务维护；本任务只读不写，不清理。

## 10. 月度检查清单

- [ ] dry-run 清单已核对，行数与监控一致
- [ ] 未来 2 个月分区已存在
- [ ] 无 DEFAULT 分区（或已处理）
- [ ] 运行退出码 0；审计 archive/done 与 drop/done 成对
- [ ] 归档对象数量 = dropped 分区数量
- [ ] 汇总表行数未变化
- [ ] 告警日志无 critical；webhook 可达
- [ ] 归档桶生命周期/版本控制正常
