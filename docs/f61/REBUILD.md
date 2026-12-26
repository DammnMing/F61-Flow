# 资产索引重建与增量计划

本模块只处理调用方提供的本地源图、归属证据和离线项目快照。沿用[第二轮索引](SYNC.md)及[迁移规则](MIGRATION.md)。

## 验收范围

- 在独立库初始化或从旧索引重建，保留旧编号、版本和未决记录。相同输入重跑无新增，中断后可重试。
- 按款色核对账号归属。通用素材按授权目标分发，同一目标按内容去重。归属不明或冲突时冻结，单文件更新只计划新增内容。
- 只读核对本地源图、云端映射、回收和恢复状态。受保护项目、暂停账号和未决操作不得进入可执行范围。
- 不改生成队列，不连接云端。实际回收、建项目和全量上传均须单独确认。

## 调用方式

`gflow_cli.f61_rebuild` 提供 Python 接口。输入为调用方核验过的完整授权范围、第二轮的 `Asset` 列表、款色到候选账号集合的映射，以及按目标隔离的完整 `Entry` 快照。不要把读取失败当作空快照。账号使用稳定摘要，项目使用规范 UUID。保护清单和暂停清单必须显式传入，不能靠名称猜测。首轮测试项目放入保护清单，暂停账号放入暂停清单，旧任务余量不参与本流程。

```python
from gflow_cli.f61_rebuild import Scope, inspect_target, rebuild

scope = Scope(frozenset(verified), frozenset(paused), frozenset(protected))
with rebuild(scope, assets, owners, base=previous) as candidate:
    unresolved = candidate.unassigned()
    report = await inspect_target(scope, candidate, target, entries)
```

- 首次使用传入 `previous=None`。后续传入已提交的第二轮索引。重建在内存副本完成，保留旧映射、任务、历史、未决操作和回收清单。源库始终不写。需要保存时，在上下文内用 `candidate.db.backup(destination.db)` 备份至独立的新空索引，再重新打开核对。禁止覆盖原库。中断时丢弃未验收副本，从上次完整索引重放。
- 输入允许增量。改图须提供更高修订号和新版本，同版本换内容拒绝整批。缺行不会删除旧记录。缺少归属证据时沿用已确认分配，首次无证据只登记。首次显式提供空集合、未知账号或多个候选时也会写入冻结记录。新证据与原分配冲突时同样冻结。已撤销或冲突冻结的分配须核实后用原有 `Index.assign` 解除。暂停或受保护的目标不参与计划。
- `plan` 按内容列出可复用、缺失、可恢复、待对账或冲突。仅 `missing` 表示待补项。缺图、编号不符、来源不明或状态冲突见 `issues`。未决恢复逐项核对条目、媒体和原集合，`waiting` 继续等待，`refile` 待核实归档，`observed` 只表示快照已可见，不完成原意图。
- `cleanup` 默认为保留一份的重复项预览。指定 `migrate=[媒体编号, ...]` 才预览指定旧副本，排除原因见 `exclude`。归档未决的副本排除在清理范围外。迁移或回退中断时仅返回恢复核对结果与排除原因，增量计划和清理候选均为空。不签发执行摘要，不写回历史。执行和回退仍走第二轮独立确认流程。

## 验证边界

离线运行 `python -m pytest -q tests/test_f61_rebuild.py`。不新增表、依赖、命令或 MCP 接口。真实目标授权、快照完整性、归档可见性和实际同步需另行联调。
