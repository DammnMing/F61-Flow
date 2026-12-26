# 双账号离线联调

## 验收场景

- 给定 78 个抽象任务、两个授权目标和替身执行器，允许不同账号重叠执行，同账号始终串行，每个任务只执行一次。
- 按现有资产归属和三图映射限定可用项目。遇到暂停、未授权、额度耗尽、归属冲突或待对账时，禁止执行受影响任务。
- 按执行器资源快照控制新领取。缺测或过载时停止新增，已有任务允许完成，连续稳定后逐级恢复。
- 领取、去重和恢复由队列入口负责。调度只传入已选目标及任务，不写队列，不调用真实生成。

## 调用方式

`gflow_cli.f61_dispatch.dispatch` 是异步单轮入口。传入 A 已登记的队列、B 的隔离索引和授权范围、完整账号池、指定通用图摘要、C 的执行器树采样，以及提交和下载回调。以下调用只描述联调接口，测试用例提供可运行的替身。

```python
window, results = await dispatch(
    queue=queue, keys=keys, index=index, scope=scope, common=common_digest, reports=reports,
    accounts=accounts, budget=budget, previous=window, sequence=sequence,
    sample=sample, submit=submit, download=download,
)
```

- 首次使用 `Window()`。同一调度循环应等待本轮结束，刷新账号、授权、剩余额度和采样，再带回返回的窗口。不要并发启动多轮。采样须覆盖两个执行器的共同进程树，失效或不完整传 `None`。切换监测运行时重置窗口。
- `Budget` 由调用方指定 `rss` 字节和 `descendants` 数量上限、并发上限和连续稳定次数。沿用[调度策略](SCHEDULING.md)。一轮可用名额由同一份快照决定，轮中不撤回已发出的领取。
- 调度按键顺序查询冻结记录，正反面使用该款色当前版本，通用图按摘要限定。调用方按目标传入 B 的最新审计报告，形如 `reports[target] = await inspect_target(scope, index, target, rows)`。三个不同摘要须在同一授权项目有有效映射，审计计划与同步任务均为 `ready`。未提供报告或归档未决时暂停对应素材。暂停、保护项目、迁移中、素材待核对或清单归属冲突均不放行。
- 每轮每账号最多一次尝试。返回字典只记录尝试过的键，值为队列结果或 `error`。单个回调异常不取消其他账号。异常后以队列实际状态为准，恢复和补取走 A 的入口。未尝试的任务不写状态，空结果不能作为整批完成的判据。
- 验证命令为 `python -m pytest -q tests/test_f61_dispatch.py`。只使用合成图、临时库和异步替身。真实账号会话隔离、生产预算、配额刷新、素材绑定及真实吞吐仍待单独验证。

领取后在 A 的 `prepare` 阶段复核素材，归属失效时停止提交，保留 `claimed` 供恢复。提交异常保留 `pending`，下载异常保留 `download`。同款版本跨批次已被占用时跳过队列标记的 `duplicate`，继续选择后续任务。若在筛选后发生竞争，以原子领取返回值为准。
