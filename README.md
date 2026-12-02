# Kubernetes 有状态 Pod 供盘演练 API（FastAPI + Docker Compose）

一个用 FastAPI 实现的**有状态 Pod 供盘演练服务**：内置两个带容量上限的可用区
（`az-a` / `az-b`），用内存假云盘后端模拟 Kubernetes 供给 PVC 时的异步建盘/删卷。
重点演练题目要求的故障语义：

> 供盘等待超时后，旧区的盘**仍可能迟到建成**；超时可换到另一个有余量的可运行区；
> 换区后只绑定新尝试建成的卷并返回卷号与部署区；旧尝试迟到建成的卷必须删除，
> **确认未建成或删除成功后才归还旧区容量**；建盘/删卷期间同区有余量仍可受理，
> 并发不得超配。

服务自带 `/control` 控制面，可以用 API 请求**手动决定每一次本地建盘、删卷的结果**
（建成 / 失败 / 迟到建成 / 删除失败重试 / 删除成功），并附 `scripts/demo.sh` 一键演示
（含“删卷重试成功后，小 PVC 接续、大 PVC 继续等”的事件驱动接续幕）和两套自测：
`scripts/selftest.py` 端到端 HTTP 自测（78 项断言）与
`scripts/test_capacity_events.py` 进程内确定性事件自测（63 项断言）。

---

## 1. 快速开始（Docker Compose，推荐）

```bash
docker compose up --build        # 构建并启动，监听 http://127.0.0.1:8000
curl -s http://127.0.0.1:8000/healthz
# {"status":"ok","service":"disk-provision-drill","version":"1.0.0"}

# 交互式 API 文档： http://127.0.0.1:8000/docs
# 引导式 curl 演示（自动跑完“换区 + 旧卷迟到 + 删除”全流程）：
bash scripts/demo.sh
```

Compose 为演示设置了两个各 **20 GiB** 的可用区、默认建盘超时 2s、删卷重试间隔 1s
（见 `docker-compose.yml` 的环境变量；可用 `DRILL_PORT=8010 docker compose up` 改端口）。
等待容量的演练由**容量归还事件**接续，不存在轮询间隔需要调参。

没有 Docker 时也可以直接用 Python 运行（已在 Python 3.11 + FastAPI 0.165 验证）：

```bash
python3 -m pip install -r requirements.txt
ZONE_CAPACITIES='{"az-a": 20, "az-b": 20}' \
CREATE_TIMEOUT_SECONDS=2 DELETE_RETRY_DELAY_SECONDS=1 \
python3 -m uvicorn app.main:app --host 0.0.0.0 --port 8000
```

一键自测（会自己拉起一个 30 GiB 双区的临时 uvicorn，结束后自动关闭）：

```bash
python3 scripts/selftest.py --spawn
# 或对已运行的 Compose 栈跑同一套断言：
python3 scripts/selftest.py --base-url http://127.0.0.1:8000
```

> `scripts/selftest.py` 只用 Python 标准库发 HTTP；`--spawn` 模式需要运行它的
> Python 能 `import uvicorn`（即装过 `requirements.txt` 的解释器）。

---

## 2. 核心模型与容量不变量

### 2.1 资源

- **可用区 Zone**：`{zone, capacity_gib, held_gib, free_gib, occupancy[]}`，容量来自
  `ZONE_CAPACITIES`。`held_gib` 是该区所有“仍占容量的尝试”的大小之和。
- **演练 Drill**：一次“给有状态 Pod 供盘”的请求，对应 `statefulset/<name>` 与
  `pvc/<name>`；包含有序的可运行区列表、PVC 大小、建盘超时、若干 **Attempt**。
- **尝试 Attempt**：在某个区发起的一次建盘，状态机：

  ```
  creating ──建盘成功──▶ bound（drill 绑定此卷，容量继续由该卷占用）
      │
      ├──建盘失败(confirmed)──▶ create_failed（立即归还该区容量）
      │
      └──等待超时──▶ timed_out（不归还容量！后台 watcher 继续跟踪云操作）
                       │
                       ├──云操作最终 failed ──▶ create_failed（确认未建成，归还容量）
                       └──云操作最终 created（迟到）──▶ late_created
                                └──自动发起删卷 ──▶ deleting
                                         ├──删除失败 ──▶ 重试新 delete op（容量仍占用）
                                         └──删除成功 ──▶ cleaned（归还该区容量）
  ```

- **云操作 / 卷**：`CreateOperation`（`cop-...`，pending/created/failed）、
  `DeleteOperation`（`dop-...`，pending/deleted/failed）、`Volume`（`vol-...`，
  available/deleting/deleted）。

### 2.2 容量记账不变量（`app/store.py`）

```
zone.held_gib == Σ size(attempt where attempt.capacity_held == True)
```

- 提交 POST 的**同一把 asyncio 锁内**完成“选区 → 校验 `held + size ≤ capacity`
  → `held += size` → 登记 Attempt → 向假云发起 create op”，因此**并发受理不会超配**；
  装不下的请求同步得到 `409 NO_CAPACITY`（响应里带各区剩余）。
- 建盘等待期间容量已占用；超时换区时**旧区预留不释放**（结果未知，可能迟到建成）。
- 一次 Attempt 的容量**恰好释放一次**，且只发生在：
  1. create op 被确认为 `failed`（确认没建成）；或
  2. 迟到卷 / 已绑定卷的 delete op 被确认为 `deleted`。
- 成功 bind 不搬动台账：该 Attempt 的预留直接成为已绑定 PVC 的占用。
- 删卷失败会用**新的 delete op 重试**，重试期间容量始终不归还。

### 2.3 换区与“只绑新卷”（`app/provisioner.py`）

每个 Drill 一个 supervisor 后台任务：

1. 对当前 Attempt 的 create 事件做 `wait_for(timeout)`；
2. `created` → 用**该 op 返回的那个 volume_id** 调 `bind()`，写入
   `bound_volume_id` / `bound_zone` 后结束；
3. `failed` → 释放本 Attempt 容量，在**下一个尚未尝试且有余量**的可运行区起新 Attempt；
4. `timeout` → 置 `timed_out`，**为旧 Attempt 单独 arm 一个永不超时的
   `watch_superseded_attempt`**，然后立即在另一个有余量的区起新 Attempt；
5. 若所有提交的区都已尝试完仍未成功，Drill 置 `failed`（旧尝试的后台清理继续，
   容量按规则归还）；若还有未尝试区但当前没容量，则进入 `waiting_capacity`
   并由容量归还事件接续（见 2.4，不再定时重新选区）；

旧 Attempt 的 watcher 等到云操作终态：失败则释放旧区容量；成功（迟到卷）则自动
`DeleteVolume`（带失败重试），删除确认后才把旧 Attempt 置 `cleaned` 并归还旧区容量。

### 2.4 等待容量：事件驱动接续（取消定时选区）

当一个演练还有**未尝试的可运行区**、但这些区当前都放不下它的 PVC 时，演练进入
`waiting_capacity`。旧实现会按固定间隔反复重新选区（轮询）；现改为**纯事件驱动**：

1. supervisor 在 Store 锁内登记一个 `CapacityWaiter`（记录仍可尝试的区与 PVC 大小），
   然后停在该 waiter 的 `asyncio.Event` 上，**不再发起任何定时选区**；
2. 容量只在两处归还——建盘 op 被确认 `failed`（确认没建成）、或删卷 op 被确认
   `deleted`——二者都在**同一把 Store 锁内**调 `_notify_capacity_freed`；
3. 一次归还只唤醒**确实能用这笔容量**的等待演练，三个条件同时满足：
   - 归还容量的区在该演练提交的**可运行区列表**中；
   - 该区该演练**此前没有尝试过**（已尝试的区不会被重复选择）；
   - 归还后的**剩余余额放得下它的 PVC**（`held + size ≤ capacity`）。
4. 被唤醒后仍通过加锁的 `start_failover` 按**发起时的实际余额**占额：若余额已被并发
   的新申请先占用，该演练重新登记 waiter 继续等。因此与新申请并发也**不会超配**；
5. **登记 waiter 与“是否已有空位”的判定在同一把锁内原子完成**：即使容量恰好在演练
   进入等待的同一刻归还，事件也不会丢失，登记时会立即看到空位并唤醒；
6. 一笔归还余量足够时，**可以一次接续多笔等待演练**（每个 waiter 被唤醒后各自重新
   校验余额、依次占额，直到余额不足为止）；
7. 删卷 op 失败后的重试期间**不归还容量**，因此不会产生唤醒；只有重试的新删卷 op
   确认 `deleted` 后才归还并触发接续；
8. `/control/reset` 会取消全部后台任务、清空 waiter 登记表并递增 **epoch**。旧一代
   waiter 上的事件不会被新一代的容量归还设置，旧等待项不可能被“复活”。

相关历史事件：`waiting_for_capacity` →（容量归还）→ `capacity_available_resuming`
（detail 中带 `woken_by_zone`），归还动作还会在释放者的 history 里记录
`capacity_release_woke_waiters` 及被唤醒的 drill 列表。

---

## 3. HTTP API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 健康检查 |
| GET | `/` | 服务索引 |
| GET | `/docs` | Swagger / OpenAPI 交互文档 |
| GET | `/api/v1/zones` | 两区容量台账 + 占用明细 |
| POST | `/api/v1/drills` | 提交供盘演练 `{name?, zones[], size_gib, create_timeout_seconds?}` → `201` |
| GET | `/api/v1/drills` | 全部演练（含 attempts/history） |
| GET | `/api/v1/drills/{id}` | 单个演练完整状态 |
| DELETE | `/api/v1/drills/{id}` | 删除已绑定卷（异步删卷，结果受 control 控制） |
| GET | `/api/v1/volumes` | 假云全部卷 |
| GET/PUT | `/control/policy` | 新操作的自动策略 `manual/success/failure` + 延迟 |
| GET | `/control/create-ops` | 建盘操作列表（可 `?status=pending`） |
| GET | `/control/delete-ops` | 删卷操作列表 |
| POST | `/control/create-ops/{op_id}/resolve` | **控制建盘结果** `{outcome:"created"|"failed", error?}` |
| POST | `/control/delete-ops/{op_id}/resolve` | **控制删卷结果** `{outcome:"deleted"|"failed", error?}` |
| POST | `/control/scenarios/late-switch` | 一键脚本化“换区+旧卷迟到”场景 |
| POST | `/control/reset` | 清空全部演练/操作/卷与台账（演示可重复） |
| GET | `/control/snapshot` | 全量调试快照 |

错误统一为 `{"error":{"code","message","details"}}`：`400 INVALID_REQUEST`、
`404 DRILL_NOT_FOUND / *_OP_NOT_FOUND`、`409 NO_CAPACITY / OP_ALREADY_RESOLVED /
DRILL_NOT_BOUND / DRILL_STATE_CONFLICT`、`422` 参数校验。

---

## 4. API 请求演示：手动控制建盘与删卷结果

下面是 `scripts/demo.sh` 的等价手写 curl 序列（Compose 默认端口 8000，
区容量 20 GiB；`jq` 仅用于取 ID，也可直接从响应里复制）。

### 4.1 准备：重置 + 看容量

```bash
B=http://127.0.0.1:8000
curl -X POST $B/control/reset
curl -s $B/api/v1/zones | jq '.zones[] | {zone,capacity_gib,held_gib,free_gib}'
# az-a / az-b: capacity 20, held 0, free 20
```

### 4.2 提交演练：Pod 可运行区 [az-a, az-b]，PVC 10Gi，超时 5s

```bash
curl -X POST $B/api/v1/drills -H 'Content-Type: application/json' \
  -d '{"name":"demo-late-switch","zones":["az-a","az-b"],
       "size_gib":10,"create_timeout_seconds":5}' > /tmp/d.json

DID=$(jq -r '.drill.drill_id' /tmp/d.json)
OPA=$(jq -r '.drill.attempts[0].create_op_id' /tmp/d.json)
# 第一个 Attempt 已在 az-a 登记建盘操作 cop-...，且 az-a 立刻 held=10
curl -s $B/api/v1/zones | jq -c '.zones[] | {zone,held_gib}'
# {"zone":"az-a","held_gib":10} {"zone":"az-b","held_gib":0}
```

### 4.3 不解决第一个建盘操作，等 5s 超时 → 自动换到 az-b

```bash
# 轮询直到出现第二个 attempt（约 5s）
until [ "$(curl -s $B/api/v1/drills/$DID | jq '.drill.attempts | length')" = "2" ]; do
  sleep 0.2; done
curl -s $B/api/v1/drills/$DID | jq '.drill.attempts[] | {seq,zone,state,reason,create_op_id}'
# seq1 az-a timed_out reason=initial        create_op_id=$OPA（容量仍 held=10）
# seq2 az-b creating  reason=create_timeout create_op_id=OPB
OPB=$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.attempts[1].create_op_id')
```

### 4.4 控制“新尝试”建盘结果为建成 → 只绑定新卷，返回卷号与部署区

```bash
curl -X POST $B/control/create-ops/$OPB/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"created"}'
# → operation.status=created, operation.volume_id=vol-<new>（位于 az-b）

until [ "$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.status')" = bound ]; do sleep 0.1; done
curl -s $B/api/v1/drills/$DID | jq '.drill | {status,bound_volume_id,bound_zone}'
# { "status": "bound", "bound_volume_id": "vol-xxxx", "bound_zone": "az-b" }

curl -s $B/api/v1/zones | jq -c '.zones[] | {zone,held_gib}'
# az-a held=10（旧结果未知，不归还）；az-b held=10（新卷已绑定）
```

### 4.5 控制“旧尝试”建盘**迟到建成** → 服务自动删旧卷

```bash
curl -X POST $B/control/create-ops/$OPA/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"created"}'
# → 旧 op 此刻才 created，并产生 vol-<old>（az-a）；后台 watcher 自动发起删卷

# 等自动删卷操作出现
until [ -n "$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.attempts[0].delete_op_ids[-1]')" ]; do
  sleep 0.05; done
DOPA=$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.attempts[0].delete_op_ids[-1]')

# 控制删卷结果为删除成功
curl -X POST $B/control/delete-ops/$DOPA/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"deleted"}'

# 旧 Attempt cleaned 后，旧区容量才归还
until [ "$(curl -s $B/api/v1/drills/$DID | jq -r '.drill.attempts[0].state')" = cleaned ]; do
  sleep 0.1; done
curl -s $B/api/v1/zones | jq -c '.zones[] | {zone,held_gib,free_gib}'
# az-a held=0 free=20  ✅ 旧区容量在删除确认后归还
# az-b held=10 free=10 ✅ 新绑定卷继续占用

curl -s $B/api/v1/volumes | jq -c '.volumes[] | {volume_id,zone,state}'
# vol-<old> az-a state=deleted；vol-<new> az-b state=available
```

演练的完整时间线可在 `GET /api/v1/drills/{id}` 的 `history` 中按序看到：
`submitted → create_wait_timeout → failover_started → bound →
late_volume_detected → delete_started →
late_volume_deleted_capacity_released → old_attempt_cleaned`。

### 4.6 控制建盘失败 / 删卷失败与重试

```bash
# 建盘直接失败：supervisor 确认“未建成”，立即释放该区并换区
curl -X POST $B/control/create-ops/cop-xxxx/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"failed","error":"disk backend 500"}'

# 删卷先失败：watcher 记录失败，按 DELETE_RETRY_DELAY_SECONDS 用新 dop 重试
curl -X POST $B/control/delete-ops/dop-xxxx/resolve \
  -H 'Content-Type: application/json' -d '{"outcome":"failed","error":"DeleteVolume 500"}'
# 随后 GET /api/v1/drills/{id} 可见 attempts[].delete_failures 增加、
# delete_op_ids 出现新的 dop；再把新 dop resolve 成 deleted 即可归还容量。
```

### 4.7 不想手动一步步控制？两个一键方式

```bash
# A. 脚本化完整“换区 + 旧卷迟到 + 自动删”时序（服务端按延迟自动 resolve）
curl -X POST $B/control/scenarios/late-switch -H 'Content-Type: application/json' \
  -d '{"size_gib":10,"create_timeout_seconds":1.0,
       "late_success_delay_seconds":2.2,"delete_delay_seconds":0.1}'

# B. 把“新操作”策略改成自动成功（对之后新建的 op 生效）
curl -X PUT $B/control/policy -H 'Content-Type: application/json' \
  -d '{"create_mode":"success","create_delay_seconds":0.2,
       "delete_mode":"success","delete_delay_seconds":0.1}'
curl -X PUT $B/control/policy -H 'Content-Type: application/json' \
  -d '{"create_mode":"manual","delete_mode":"manual"}'   # 恢复手动控制
```

---

## 5. 并发与容量超配的验证方式

`scripts/selftest.py` Phase 1 并发向仅含 `az-a`（cap 30 / 20）的区同时提交
`cap/size + 2` 个 10GiB 请求：

- 恰好 `cap/size` 个返回 `201`（30GiB→3 个，20GiB→2 个），其余全部 `409 NO_CAPACITY`；
- 提交结束后 `held_gib == capacity_gib`，没有任何超配；
- 被受理的请求其建盘操作都还 pending——证明“建盘等待期间已占容量且同区并发受理
  不超配”。Phase 3 还验证删卷 pending 期间同区新申请被受理、删卷失败重试期间容量
  不释放、删除确认后才释放。

新增的 Phase 7/8 与 `scripts/test_capacity_events.py` 专门覆盖事件驱动接续：

- **Phase 7（HTTP）**：占满 `az-a`，小 PVC(8GiB) 与大 PVC(15GiB) 从 `az-b` 入场后
  建盘失败进入等待；删卷先失败（两者都不唤醒、容量仍占），重试成功只归还 10GiB →
  小 PVC 立即以 `reason=capacity_freed` 在 `az-a` 接续，大 PVC 继续等待；再归还一笔
  后大 PVC 才接续，全程台账不超配；
- **Phase 8（HTTP）**：一次删卷确认同时唤醒多个等待者并依次占额到恰好顶格；
  `/control/reset` 后旧等待项 404，新一代容量归还不会产生任何“僵尸唤醒”；
- **进程内事件自测（63 项）**：确定性地构造“容量在进入等待的同一刻归还”的两种交错
  顺序（各重复 20 次）、只唤醒符合三条件的等待者、余量不足不唤醒、单笔归还接续多笔、
  与新申请并发不超配、reset epoch 隔离，以及“停放期间 `start_failover` 零调用”
  （证明定时选区已取消）。

---

## 6. 配置项（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `ZONE_CAPACITIES` | `{"az-a": 100, "az-b": 100}` | 两区容量（GiB），JSON 对象或 `az-a:20,az-b:20` |
| `CREATE_TIMEOUT_SECONDS` | `2` | 建盘等待默认超时；请求体 `create_timeout_seconds` 可覆盖（0.2–300） |
| `DELETE_RETRY_DELAY_SECONDS` | `1` | 删卷失败后重试间隔 |
| `HOST` / `PORT` | `0.0.0.0` / `8000` | uvicorn 监听 |

> 已移除旧的 `WAIT_POLL_SECONDS`：等待容量的演练改为事件唤醒，没有轮询循环。

---

## 7. 与真实 Kubernetes 的对应关系

本服务是**演练/模拟器**：不连接真实集群或云账号。`examples/k8s-statefulset.yaml`
给出了该 API 对应的真实对象形态——`StatefulSet` + `volumeClaimTemplates`（10Gi）+
`WaitForFirstConsumer` 的 `StorageClass`（`zones: az-a,az-b`）+ 区拓扑约束。
真实链路中 `app/provisioner.py` 的 supervisor/watcher 对应 provisioner 的
CreateVolume 轮询、超时换区与孤儿卷 GC；`app/simcloud.py` 的 control resolve 对应
人为注入的云盘结果，便于演练和测试。

---

## 8. 交付核对（本次实际执行）

**本次改动（事件驱动容量接续，取消定时选区）：**

- `app/store.py`：新增 `CapacityWaiter` 与等待登记表 `_capacity_waiters`、
  `register/unregister_capacity_waiter`、`_notify_capacity_freed`；容量归还点
  （`_release_capacity_locked`，即建盘确认失败 / 删卷确认成功的统一出口）在锁内
  按“可运行区包含该区 + 未尝试过 + 余额放得下 PVC”三条件精准唤醒；`reset()`
  递增 epoch 并清空登记表，旧等待项不可被新一代归还唤醒；
- `app/provisioner.py`：`_wait_for_candidate` 由 `asyncio.sleep` 轮询改为在
  waiter 事件上停放，每轮在锁内重新登记（事件丢失免疫），占额仍走加锁的
  `start_failover`，正确传播 `CancelledError`；
- `app/config.py` / `docker-compose.yml` / `app/api.py`：移除 `WAIT_POLL_SECONDS`
  及快照中的对应字段，snapshot 改报 `capacity_wait_mode`；
- `scripts/demo.sh`：新增 Act 3，完整 API 演示“删卷失败→重试成功→小 PVC 接续、
  大 PVC 继续等→再归还后大 PVC 接续”；
- `scripts/selftest.py`：新增 Phase 7/8（54 → 78 项断言），移除 spawn 环境里的
  `WAIT_POLL_SECONDS`；
- 新增 `scripts/test_capacity_events.py`：63 项进程内确定性断言，专门覆盖进入等待与
  容量归还的交错、唤醒三条件、一笔多接续、并发不超配、reset epoch、无轮询。

**已验证（在本沙箱内真实运行）：**

- `python3 -m compileall` 与全部脚本编译通过；`docker compose config` 渲染通过、
  Compose/K8s YAML 解析通过、`bash -n demo.sh` 通过；
- 用与 Compose 相同的环境（`ZONE_CAPACITIES={"az-a":20,"az-b":20}`、超时 2s、
  删卷重试 1s）直接以 `uvicorn app.main:app` 启动在 127.0.0.1:8000，
  `bash scripts/demo.sh` 退出码 0，三幕全部成功（含 Act 3 事件接续各断言）；
- `python3 scripts/selftest.py --spawn`（30GiB 双区临时服务）：
  **78 passed, 0 failed**；`scripts/test_capacity_events.py`：**63 passed, 0 failed**；
- 服务日志中无 traceback。

**未完成 / 本环境限制（如实说明）：**

- 本沙箱**没有 Docker daemon，也无 root / fuse / slirp 等 rootless 依赖**，因此
  `docker compose up --build` 的镜像构建与容器启动未能在此处实际执行；已下载静态
  docker CLI + compose 插件并通过 `docker compose config` 校验编排文件，且用同版本
  依赖（fastapi 0.165.0 / uvicorn 0.55.0 / pydantic 2.14.4，与 `requirements.txt`
  钉版一致）在宿主机直接运行等价 CMD 完成全部功能验证。在有 Docker 的机器上按
  第 1 节操作即可；若构建时拉取 PyPI 包失败，可放宽 `requirements.txt` 版本或配内网镜像。
- 这是**进程内模拟**，没有对接真实 Kubernetes API / 云盘；K8s 清单仅为映射示例，
  未在集群中 apply。
- 状态保存在内存，`/control/reset` 或重启即清空（演练 API 的预期行为）；
  未做鉴权/多副本（后台任务、事件与台账依赖单进程 asyncio 锁；Compose 也只部署一个副本）。

**复现实验的最短命令：**

```bash
# 终端 A（有 Docker 时）
docker compose up --build
# 终端 B
bash scripts/demo.sh                                              # 含 Act 3 事件接续
python3 scripts/selftest.py --base-url http://127.0.0.1:8000     # 78 项 HTTP 断言
```

无 Docker 时（两个终端）：

```bash
# 终端 A：用 Compose 同款环境变量启动
python3 -m pip install --user -r requirements.txt
ZONE_CAPACITIES='{"az-a": 20, "az-b": 20}' \
CREATE_TIMEOUT_SECONDS=2 DELETE_RETRY_DELAY_SECONDS=1 \
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000

# 终端 B：演示与两套自测
bash scripts/demo.sh                                              # 默认 BASE_URL=http://127.0.0.1:8000
python3 scripts/selftest.py --base-url http://127.0.0.1:8000
python3 scripts/test_capacity_events.py                          # 63 项进程内事件断言
# 或完全自包含、自动启停临时服务：
python3 scripts/selftest.py --spawn
```
