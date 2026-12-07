# DAG 使用指南

DAG = Directed Acyclic Graph（有向无环图）。适合有限任务依赖，不替代原有 enum + match 状态机。

## API

| API | 用途 |
|---|---|
| DagNode<P> | id、depends_on、业务 payload |
| Dag::new(nodes, &limits) | 完整校验，生成不可变依赖索引 |
| run_dag | 不落库执行 |
| run_stored_dag | 复用 Store<TaskKey,O>，每节点保存结果 |
| DagInput | 当前 ID、payload、直接依赖输出、取消令牌 |
| DagLimits | 最大节点/边数、有界并发、整次执行超时 |

默认 128 节点、1024 条边、并发 4、30 秒。节点 ID 采用最长 128 字节的 ASCII 字母数字、下划线、连字符和点。拒绝空图、重复节点、缺失/重复依赖和任意环（含自环）。构造时和执行时都检查节点/边预算。模型 JSON 应先在宿主限制输入字节，并校验 payload 的业务权限、参数和成本。

## 调度

```mermaid
flowchart TD
 A[内容规划] --> B[SVG]
 A --> C[旁白]
 C --> D[TTS]
 B --> E[组装]
 D --> E
```

Kahn 算法验证无环；运行时以剩余依赖计数和就绪队列调度。C 完成即可释放 D，不必等待无关的 B。并发限制包含节点执行及 Store I/O。每节点仅得到直接依赖的 Arc 输出，避免扇出复制大结果。返回按 ID 排序的 BTreeMap，不保证节点启动/完成顺序在不同并发配置下相同。大产物应由宿主存放，输出轻量引用。

## 失败和恢复

默认首错返回节点 ID 与错误，停止调度、丢弃其他在途 futures；失败节点不释放后继。已确认保存的结果可复用。超时/取消覆盖调度和存储；节点调度、开始及完成边界再次检查截止时间和取消状态，防止不 yield 的节点完成后继续放行后继。但只支持协作式异步中断，不撤销已经发送的外部请求或阻塞工作；已保存结果仍可复用。DagInput.cancel 在运行结束/被丢弃时取消；宿主须传播给子任务，不能只依赖令牌实现硬中断。

run_stored_dag 采用现有 TaskKey(run_id, batch_id=dag_id, task_id=node_id)。重跑必须使用相同计划版本、节点、依赖、payload、外部输入及实现版本。更改任何输入请用新的 dag_id（不要与普通批次共用相同键空间）。框架不对任意泛型 payload 自动计算指纹，也不会替宿主校验历史结果是否过期。保留的结果必须属于同一完整计划；不要单独删除上游缓存而保留下游结果，否则重算上游后可能复用过期下游。需失效时使用新 dag_id，或由宿主整体清理。读取按拓扑依赖进行，缺失节点才执行；已保存节点跳过 job。CAS 不能阻止并发重复工作，写入失败或中断可能已保存，应重新读取。生产使用执行权协调和业务幂等；MemoryStore 只能进程内恢复。没有自动重试或永久失败状态。

## Agent 接入

模型可生成有限 JSON 节点计划；Rust 反序列化到白名单枚举 payload、校验权限及资源限制，再调用 Dag::new。Graph 不依赖 Agent，不内置工具注册、模型调用、动态重规划、人工审批或 Token 预算。复杂循环仍用状态机，可在一个节点内调用有限修复流程。

教学：[pecs-example](https://github.com/pecs-labs/pecs-example)。本次初始实现需在真实 Rust 工具链执行测试。

## 执行事件

run_dag_with_events / run_stored_dag_with_events 与原 API 共用执行器，观察器接收 NodeStarted、NodeCompleted、NodeReused、NodeFailed、RunFinished。事件只含节点 ID 和安全错误码，不含 payload 或产物。节点开始包含 Store 查询，复用和实际执行成功分别标记；保存成功才放行后继。首错、取消、超时会终止整图，可能存在已开始但没有单独结束事件的节点，前端应根据 RunFinished 将未终结节点标记为中断/未执行，不推断为成功。宿主直接丢弃 future 无法保证终态回调。拓扑可通过 Dag::nodes() 的 id/depends_on 读取；展示给前端时只导出必要字段。
