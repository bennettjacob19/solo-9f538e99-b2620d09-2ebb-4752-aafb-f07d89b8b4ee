# 虚拟盘 · 在线增量备份

Flask + SQLite 的虚拟盘在线增量备份演示。一块 4 KiB，共 128 块，初始全零。网页可读写任意块、启动/暂停/继续/中止导出、下载增量包、淘汰中间恢复点；同一时间只允许一份备份，备份导出与恢复点淘汰互斥。

## 运行

```bash
docker compose up --build
# 打开 http://localhost:8080
```

数据卷 `vdisk-data` 挂载到 `/data`：`vdisk.db`（虚拟盘 + 元数据）与 `packages/`（增量 zip）。删除卷即重置为全零盘。

本地不带 Docker 时：

```bash
pip install -r requirements.txt
VDISK_DB=./data/vdisk.db VDISK_PACKAGES=./data/packages python -m vdiskbackup
```

## 增量语义

- 每个块有 `dirty` 标记：上次成功备份*开跑*之后被写过即为脏。
- 备份开始（`POST /api/backup/start`）在一个 SQLite 事务里：取基准 → 把当前所有脏块的**当时正文**冻结进 `backup_items` → 清 dirty。
- 因此只导出「上次成功备份开跑到本次开跑之间写过的块」，正文是本次开跑瞬间的值。首次备份以全零盘为基准（`base_backup_id=0`）。
- 导出期间写入照常提交，会再次置 dirty，留给下一次备份。
- 成功：zip 先写临时文件、fsync、sha256、原子 rename，再记成功。
- 中止/失败：冻结块重新置 dirty，可重跑；重跑新建备份号但**沿用原基准**（`retry=true` 只允许重跑最近一次中止/失败）。旧的成功包一直保留，可继续下载。
- 「导出耗时」只计活跃导出（暂停时间另计），「写盘耗时」累计 zip 写入 + fsync/哈希/rename 实际耗时。
- 「额外保管的旧块数峰值」= 冻结快照副本 + 导出时读入内存的批量副本的最大值（字节数 = 块数 × 4 KiB）；页面同时显示进程 RSS 峰值（含内存）。

## 包格式

```
manifest.json        # backup_id, base_backup_id, base_kind, block_size, block_count, blocks[]
blocks/NNNN.bin      # 每块 4 KiB 原始正文
```

`blocks[]` 每项含 `id`、`file`、`size`、`sha256`。

## 恢复点淘汰（中间检查点回收）

值班员可在备份页输入一个**中间恢复点**编号，回收它占用的 ZIP 空间。规则与保证：

- **只处理完整、无分支的线性链**：沿成功备份链，每个可下载包的基准是上一个可下载包（首个基准为全零盘 0）。断链、分叉、包缺失一律拒绝；最后一个恢复点没有后继可改接，不能淘汰。
- **改接语义**：把直接依赖待淘汰点的增量包与待淘汰点的增量合并，改接到待淘汰点原先的基准；后继包**沿用原备份编号、原文件名与 ZIP 格式**（`ZIP_DEFLATED`、相同条目布局），manifest 额外记录 `rebased_old_base`。
- **逐块一致**：清零也是一次改写，零块不会被当作「未变」丢弃。切换前后对每个保留点做整盘物化比对，任何一块（含全零块）不一致即中止，原链不动。
- **失败不切链**：新 ZIP 先写临时文件、fsync、sha256、自检并通过盘面证明后，才在一个 SQLite 事务里切换元数据，再原子 `os.replace` 换文件。新包生成或切换任一步失败，旧包原样可下载；崩溃重启时，未提交的事件标记失败，已提交但未完成换文件的事件借硬链接 tombstone 回滚到切换前。
- **下载不中断**：切换后新请求只能下载保留点的包（待淘汰点返回 404 并说明）；已开始的下载保留旧 inode，可收完原 ZIP。淘汰不等待慢下载，页面显示「旧 ZIP 已释放字节」与「仍被在途下载占用字节」，下载结束后占用归零。
- **互斥与并发**：淘汰与备份导出共享一把进程内锁，互为互斥；盘块读写不拿这把锁，淘汰期间照常读写。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/disk` | 全部块 id/dirty/rev/updated_at |
| GET | `/api/block/<id>` | 单块 hex、预览、非零字节数 |
| PUT | `/api/block/<id>` | JSON `{"data": "zero"|hex|base64}`，或原始 4096 字节 body |
| POST | `/api/backup/start` | `{"delay_ms": 0, "retry": false}` |
| POST | `/api/backup/delay` / `pause` / `resume` / `abort` | 控制运行中的导出 |
| POST | `/api/prune/start` | `{"backup_id": N}` 淘汰中间恢复点 N |
| GET | `/api/status` | 进度、耗时、留存/RSS 峰值、历史、可下载包、淘汰与下载占用 |
| GET | `/download[?id=N]` | 下载最新/指定保留点成功包（已淘汰点返回 404） |

注：控制接口是进程内状态，服务多线程（waitress）单进程运行；不要横向扩多副本共享同一 SQLite。
