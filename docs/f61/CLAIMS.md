# 第四轮 · 本机领取与中断恢复

本阶段提供可调用的 Python 队列，供调度和隔离测试使用。[第三轮分段入口](QUEUE.md)保持原样。两个入口没有共享防重记录，不能混跑。未接通真实提交、平台查证或下载服务，不能据此启动生产。

## 使用同一份账本

全部执行器、调度器和恢复进程共用一个本机 SQLite 文件，放在仓库外。不要分账号建库、复制运行中的数据库或放在网络共享盘。旧任务、既有成图和未决回执须在登记前单独核对。示例在独立 Python 进程中运行，使用临时主目录和替身。真实接入须传与批次相同的账号 SHA-256 摘要，禁止传邮箱。

```python
import asyncio
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from gflow_cli.f61_assets import Target
from gflow_cli.f61_claims import ClaimQueue, Entry


async def submit(key, target):
    return "sample-media"


async def download(key, target, media):
    return b"sample"


with TemporaryDirectory() as directory:
    os.environ["GFLOW_CLI_HOME"] = directory
    queue = ClaimQueue(Path(directory) / "claims.sqlite")
    owner = Target("sample-account", "sample-project")
    queue.register(Entry("job", "batch", "style", "blue", "v1", frozenset({owner})))
    state = asyncio.run(queue.execute("job", owner, submit=submit, download=download))
    assert state == "done" and queue.result("job") == b"sample"
```

- `register` 固定任务键、批次、款色、实物版本和授权目标。重放相同登记不改变状态。未知键抛出 `KeyError`，同键异内容、大小写别名和无效标识抛出 `ValueError`。调度器只读 `entry(key)` 和 `status(key)`，通过 `execute` 请求执行。
- 账号锁沿用本机进程锁，按规范化账号区分，跨项目互斥。领取在短写事务检查目标、状态与款色版本。不同账号可并行，同一款色版本跨账号、批次和任务键只允许一个持有者。回调期间不占用数据库写事务。
- 拒领结果为 `busy`、`unauthorized`、`duplicate` 或 `not_ready`，不调用执行回调。未领取的同款重复项在查询时显示 `duplicate`，占用解除后自动恢复可选。锁冲突不会触发抢占或超时重发。
- 可选的异步 `prepare(key, target)` 只能做无计费、可重复的检查，成功返回 `None`，失败抛异常。接入方须复查实时授权、额度、暂停、输入摘要及三图归属。任务键应绑定冻结输入。队列不管理外部授权或配额。
- `submit` 每次只允许提交一张，禁止内部重试。可读取 `queue.attempt(key)`，将本次标识与外部回执关联。返回已核实的唯一媒体编号。下载适配器须核对归属、解码及内容完整性并返回字节。队列本身只检查非空字节，原子保存字节、摘要和完成状态，读取时复核摘要。`done` 不等于人工验收或入库。

## 单独恢复

调用 `await queue.recover(key, target, verify=verify, download=download)`，仅原账号及项目可恢复。没有提交参数。原进程仍持锁时返回 `busy`。回调报错或取消向外传播，保留最近的持久化阶段。补取前再次核对领取标识及归属。

外层取消或超时会等待当前回调结束后再释放账号锁，不启动下一步。提交已取得的媒体编号、下载已取得的完整字节仍会落账。调用方收到超时后应先查询状态。等待时间可能超过外层超时值。适配器须设置底层操作超时，并在关联线程或子进程真正停止后才返回或抛错。退出事件循环前应先等待队列操作结束，不能遗留脱离回调的后台操作。

| 阶段 | 允许动作 |
| --- | --- |
| `claimed` | 确认原进程已释放账号锁且未写提交意图，退回 `ready`，下次由调度重新审查 |
| `pending` | 提交意图已写，包含发送前瞬间退出的情况。仅凭独立证据找到唯一对应媒体后补取 |
| `download` | 沿用原媒体编号，核实后只下载。下载异常可再次单独核实 |
| `manual` | 证据缺失或矛盾、重复媒体或空结果。保留占用等待人工核对 |
| `done` | 从 `result(key)` 读取，无需再请求下载 |

异步 `verify(attempt)` 用独立回执或平台记录核实任务键、目标、领取标识和媒体编号，返回匹配的 `Attempt` 或无法确认时返回 `None`。不得直接回显输入充当证据。临时查证错误应抛异常。无法可靠关联时禁止估算、换号或重新提交。其他独立任务仍可继续。

## 离线验证

运行 `python -m pytest tests/test_f61_claims.py tests/features/test_f61_claims_steps.py -q`。子进程在预检、提交和下载时直接退出，另测并发竞争、取消与错误归属。测试使用替身和临时账本，未验证云端可补取性、浏览器会话重建、文件按偏移续传或真实配额。
