# 接口与数据规格说明书 (`SPEC.md`)

## 1. 核心数据契约

### 1.1 坩埚出镁取样 (`CrucibleTapRecord`)

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `tap_id` | `str` | 全局唯一出镁取样编号 |
| `hearth_id` | `str` | 保温炉膛编号（如 `H01`–`H04`） |
| `sample_ts_ms` | `int` | 采样时间戳（毫秒） |
| `flux_ratio_ppm` | `float` | 精炼剂投料比例读数（可能含高基线偏移） |
| `oxide_ppm` | `float` | 氧化夹杂含量（ppm） |
| `bath_temp_c` | `float` | 熔体基准温度（可能含高基线热值偏移） |
| `target_dross_delta` | `float` | 实测除渣残余偏差目标值 |
| `is_purge_pad` | `bool` | 是否为清炉/空坩埚/填充占空记录 |
| `alloy_grade` | `str` | 镁合金牌号（默认 `AZ91D`，用于二期多牌号打包扩展） |

### 1.2 精炼规则代际 (`SmeltEpochRule`)

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `epoch_version` | `int` | 单调递增规则代际号（起始为 1） |
| `flux_clip_norm` | `float` | 精炼剂梯度 L2 范数限幅上限 |
| `oxide_alert_ceiling` | `float` | 氧化夹杂突增隔离阈值（ppm） |
| `decay_factor` | `float` | 历史微批梯度衰减系数 `[0.0, 1.0]` |
| `step_rate` | `float` | 精炼剂配比参数更新步长 |
| `weight_temp` | `float` | 风险分归一温度缩放因子（`> 0`） |
| `status` | `str` | 状态：`ACTIVE` / `SUPERSEDED` / `ROLLED_BACK` |

## 2. 关键业务不变量

1. **因果水位线不变量**：任何 `sample_ts_ms > watermark_ms` 的记录必须进入 `future_quarantined`，严禁参与当期缩放、权重、炉膛归约与梯度步进。
2. **掩码零贡献不变量**：`is_purge_pad=True` 或任一核心数值为 `NaN` / `Inf` 的记录必须被标记为掩码记录，添加任意数量掩码记录不得改变有效样本数、标准化输出、炉膛归约摘要或梯度向量。
3. **五态等价不变量**：同一有效样本集在（a）逐条流式、（b）微批、（c）全量合批、（d）乱序排列、（e）按炉膛分片并行归约五种路径下，最终梯度向量与统计摘要的逐元素最大绝对差必须 `< 1e-12`。
4. **高精度可逆撤回不变量**：对已合并分片执行撤回后，剩余炉膛聚合状态与从未合入该分片的状态差值必须 `< 1e-12`；对同一分片重复撤回保持幂等。
5. **换版与回滚隔离不变量**：当 `epoch_version` 切换或执行回滚时，梯度累积器自动隔离旧代际状态并清零旧累积量，同时拒绝将旧代际分片混入新代际归约。
6. **幂等提交与乐观锁不变量**：相同 `commit_key` 重复提交必须返回首次提交快照而不重复更新状态；规则更新或回滚若 `expected_version` 与库内当前版本不符，必须抛出版本冲突异常。
7. **多牌号混批等价不变量**：同一交错上报批次按 `alloy_grade` 分桶后，每个牌号的批内锚点缩放、氧化门控权重、`(epoch, grade, hearth)` 定点归约与新鲜控制器一步配比，必须与该牌号记录单独整批走完整流水线的结果逐元素相等（均值/梯度/配比最大绝对差 `= 0` 或 `< 1e-12`），且 `merged_digest` 完全相同；输入中任意牌号的 `is_purge_pad=True`、空坩埚/清炉行与 `NaN/Inf` 行只进入掩码，不改变任何牌号回执。
8. **试算隔离与可复现不变量**：试算仅使用请求携带（或协调器注册）的不可变候选规则快照，不读取/修改当前激活代际与在产累积器；同一 `(records, watermark_ms, candidate_rule)` 在任意次发布/回滚或并发回滚之后重算，`trial_digest` 必须逐字符相同；`commit_key` 幂等重放返回的首份回执中的 `trial_digest` 同样不变。试算期间回执顶层在产建议（`grad_vector`/`flux_weights` 及激活代际分牌号块）必须与不携带试算时完全一致。
9. **出回执决策可审计不变量**：`ReceiptIssuancePolicy.decide` 是纯函数，相同 `ReceiptDecisionContext` 必得相同 `ReceiptDecision`；每个决策必须携带 `reason_codes` 与含全部阈值和实测值的 `basis`。临近换班（`shift_change_at_ms - now_ms <= early_window_ms`，默认 5 分钟）且无复核强制时决策为 `issue/merged`（合批早出回执）；`traceability_required=True` 或显式 `split` 时为 `issue/split`（分批复核）；条件不足且未达最小记录数/最大等待时为 `defer/deferred` 并给出 `wait_deadline_ms`。
10. **线性资源不变量**：多牌号回执/试算流水线对每条记录只做常数趟扫描，聚合状态为 `牌号数 × 炉膛数` 的固定大小充分统计量，不缓存全量样本；多牌号基准的 `tracemalloc` 大小峰比（大/小数据集）必须 `<= 6.0`，且既有 `bench` 的 P95 时延与线性内存结论不得退化。

## 3. HTTP API 规范

### `GET /healthz`
返回 `200 OK`：
```json
{
  "status": "ok",
  "service": "magnesium_flux_accum",
  "active_epoch": 1
}
```

### `GET /routes`
返回 `200 OK`，包含所有已注册方法与路径列表。

### `POST /api/v1/smelting/taps`
请求体：
```json
{
  "commit_key": "batch-2026-001",
  "watermark_ms": 1700005000000,
  "records": [
    {
      "tap_id": "T-001",
      "hearth_id": "H01",
      "sample_ts_ms": 1700004000000,
      "flux_ratio_ppm": 100000000.25,
      "oxide_ppm": 18.5,
      "bath_temp_c": 685.2,
      "target_dross_delta": -0.42,
      "is_purge_pad": false
    }
  ]
}
```
返回 `200 OK`，包含 `idempotent_replay`、`epoch_version`、`active_count`、`masked_count`、`future_quarantined`、`isolated_hearths`、`grad_vector`、`flux_weights`、`digest`。

二期起回执在保留上述顶层整批字段（语义与数值完全不变，仍绑定当前激活代际与累积控制器）的同时，新增以下契约块：

- `alloy_grades`（别名 `grades`；有序列表形态见 `grade_receipts`）：以牌号为键的分牌号回执。每个 `GradeReceipt` 包含 `alloy_grade`、`receipt_id`、`active_count`、`masked_count`、`future_quarantined_count`、`assay`（即 `scaler_stats`：`sample_count/means/stds/zero_variance_flags`）、`isolated_hearths`、`grad_vector`/`mean_grad`（化验归约梯度）、`flux_weights` 与 `dosing_advice.ratio_weights`（据此给出的配比/投料建议）、`momentum_grad`、`step_index`、`merged_digest`、`hearths`。
- `grade_order`、`grade_count`、`multi_grade`：牌号清单与交错标志。
- `receipt_decision`：出回执决策，含 `decision`（`issue`/`defer`）、`mode`（`merged`/`split`/`deferred`）、`reason_codes`、结构化 `basis`（`now_ms`、`shift_change_at_ms`、`ms_to_shift`、窗口阈值、`pending_*`、`grade_count`、`complete`、`traceability_required`、`triggered_rules` 等）、`policy_version` 与人类可读 `rationale`。
- `trial`（别名 `trial_result`，仅当请求携带候选新规或协调器注册了默认候选时出现）：规则快照钉住的试算回执，含 `candidate_rule`（完整规则参数与 `epoch_version`）、`rule_digest`、`input_digest`、`grades`/`alloy_grades`（每牌号试算化验与配比）、`trial_digest`（对规则快照、输入摘要与全部牌号结果的规范 SHA-256）、`reproducible=true`。试算为纯计算，不发布代际、不推进在产梯度状态。

请求体在原契约上可选新增：

```json
{
  "commit_key": "batch-2026-002-mixed",
  "watermark_ms": 1700030000000,
  "records": [ { "tap_id": "MG-T00000", "hearth_id": "H01", "sample_ts_ms": 1700029000000,
    "flux_ratio_ppm": 100000010.2, "oxide_ppm": 21.3, "bath_temp_c": 10000685.1,
    "target_dross_delta": -0.21, "is_purge_pad": false, "alloy_grade": "AZ91D" } ],
  "receipt_mode": "auto",
  "receipt_context": { "now_ms": 1700039760000, "shift_change_at_ms": 1700040000000 },
  "trial_rule": { "epoch_version": 2, "flux_clip_norm": 1.6, "oxide_alert_ceiling": 38.0,
    "decay_factor": 0.72, "step_rate": 0.055, "weight_temp": 12.0 }
}
```

`receipt_mode` 取值 `auto`/`merged`/`split`；`trial_rule` 也接受 `trial.rule`、`trial` 直接参数映射或 `simulation.rule` 形态。非法 `receipt_mode` 返回 `400 bad_request`。

### `GET /api/v1/smelting/state`
返回当前激活规则代际、最新水位线、有效累计样本数、精炼剂配比参数向量、炉膛归约摘要与最近检查点哈希。

### `GET /api/v1/smelting/audit`
返回规则代际历史、提交与撤回审计记录以及离群炉膛隔离事件。

### `POST /api/v1/smelting/rollback`
请求体：
```json
{
  "target_epoch": 1,
  "expected_version": 2,
  "reason": "oxide_spike_recovery"
}
```
返回 `200 OK`（若版本冲突返回 `409 Conflict`），包含新激活规则及累积器隔离确认标志。

### `POST /api/v1/smelting/trial`（二期）
纯试算端点，不写入 `tap_commits`、不切换代际、不推进梯度状态。请求体同 `/taps` 的 `watermark_ms`/`records` 加 `trial_rule`（或 `trial.rule`）。返回 `{"trial": <TrialCalculation>, "active_epoch_version": 1, "active_rule": {...}}`；相同请求两次返回相同 `trial_digest`。

### `POST /api/v1/smelting/grade-parity`（二期）
请求体 `{"watermark_ms": int, "records": [...]}`，返回 `GradeEquivalenceReport`：`passed`、`tolerance`、`grades`、逐牌号 `max_mean_delta/max_grad_delta/max_weight_delta/digests_identical` 与 `purge_digest_identical`。

### `POST /api/v1/smelting/receipt-decision`（二期）
请求体为 `ReceiptDecisionContext` 映射（或包一层 `{"context": {...}}`），返回 `ReceiptDecision`（`decision/mode/reason_codes/basis/policy_version/decided_at_ms/wait_deadline_ms/rationale`）。

## 4. 命令行工具 (`magnesium_flux_accum.cli`)

- `demo`：运行合成镁合金精炼取样端到端对齐演示并输出结构化 JSON 诊断。
- `bench --items N --batches B`：执行吞吐、P95 延迟与 `tracemalloc` 峰值内存基线测试。
- `fault-replay`（别名 `fuzz`）：执行五态等价对拍、迟到炉膛撤回可逆性、高基线缩放与版本回滚故障回放；二期起末尾追加 `phase2_grade_trial_receipt`（多牌号混批等价、试算回滚复现、出回执策略与多牌号内存基准），并计入总 `passed`。
- `grade-trial`（别名 `phase2` / `grade-replay`）：独立运行二期叙事校验——三牌号交错上报与各牌号单独整批逐值一致、清炉空坩埚零贡献、候选新规试算与在产建议隔离、发布+并发回滚后试算摘要可复现、换班合批/分批复核策略与移位计划、多牌号线性内存基准；全部通过退出码 `0`，否则 `1`。
- `serve --host H --port P`：启动内置 HTTP 服务。
