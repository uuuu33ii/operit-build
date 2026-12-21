// Saga.kt —— 三期①补偿回滚：长事务 Saga 模式（每步定义补偿动作、失败逆序回滚、CheckPoint 持久化）
// 契约复用：CheckpointManager（一期冻结：FileChannel+force 原子写 + 3 份轮转 + load 返回 (node,state)）。
// 快照语义沿用二期升级版：save 的 node 参数 = 「下一待执行步骤 id」；state 内持久化
//   saga.completedSteps（已完成步骤，供逆序补偿）与 saga.phase（running|compensating|rolled-back）。
// 恢复语义：load 后若 phase=compensating，从已完成列表逆序继续补偿（崩溃也能把回滚跑完——G6 完整闭环）。
package dev.operit.orchestrator.phase3

import dev.operit.orchestrator.CheckpointManager
import dev.operit.orchestrator.GraphState
import kotlinx.serialization.json.*

class SagaStep(
    val id: String,
    val action: suspend (GraphState) -> GraphState,
    val compensation: suspend (GraphState) -> Boolean,   // 返回 true=补偿成功；补偿失败不中断后续补偿（尽量清场）
)

class SagaResult(
    val sagaId: String,
    val completed: List<String>,
    val compensated: List<String>,       // 逆序回滚已完成补偿的步骤
    val compensationFailed: List<String>,
    val failedAt: String?,               // 失败步骤 id；null=全部成功
    val error: Throwable?,
) {
    val success: Boolean get() = failedAt == null
}

class SagaOrchestrator(private val cp: CheckpointManager,
                       private val tracer: dev.operit.orchestrator.phase4.TraceSink? = null) {  // 【四期】可选埋点

    private fun trace(sagaId: String) = dev.operit.orchestrator.phase4.TraceContext.newTrace(sagaId, tracer)

    suspend fun run(
        sagaId: String, version: Int,
        steps: List<SagaStep>, state: GraphState,
    ): SagaResult {
        val completed = mutableListOf<String>()
        var current: GraphState = state
        var startIdx = 0

        // ---- 断点恢复：load 返回 (nextStepId, state)（一期冻结接口，二期 nextNode 语义） ----
        cp.load(sagaId)?.let { (nextStepId, snapState) ->
            current = snapState
            (snapState.raw["saga"]?.jsonObject?.get("completedSteps") as? JsonArray)
                ?.forEach { completed.add(it.jsonPrimitive.content) }
            when (snapState.raw["saga"]?.jsonObject?.get("phase")?.jsonPrimitive?.contentOrNull) {
                "compensating" -> {  // 崩溃发生在回滚中：按 compensatedDone 续跑剩余补偿，直到清场
                    val done = (snapState.raw["saga"]?.jsonObject?.get("compensatedDone") as? JsonArray)
                        ?.map { it.jsonPrimitive.content } ?: emptyList()
                    return compensate(sagaId, version, steps, completed, current, null,
                        alreadyDone = done.toMutableList())
                }
                "rolled-back" -> {  // 回滚已完成：node 指针=失败步骤（干净状态），从该步重试
                    val idx = steps.indexOfFirst { it.id == nextStepId }
                    if (idx < 0) return SagaResult(sagaId, completed, emptyList(), emptyList(), null, null)
                    completed.clear(); startIdx = idx
                }
                "done" -> return SagaResult(sagaId, completed, emptyList(), emptyList(), null, null)
            }
            if (startIdx == 0)
                startIdx = steps.indexOfFirst { it.id == nextStepId }.let { if (it < 0) completed.size else it }
        }

        for (i in startIdx until steps.size) {
            val step = steps[i]
            try {
                current = step.action(current)
                completed.add(step.id)
                trace(sagaId).emit("saga_step", nodeId = step.id,
                    attrs = buildJsonObject { put("op", "action"); put("ok", true) })
                current = persist(sagaId, version, completed, emptyList(), emptyList(), current,
                    next = steps.getOrNull(i + 1)?.id ?: "__done__", phase = "running")
            } catch (e: Exception) {
                trace(sagaId).emit("saga_step", nodeId = step.id,
                    attrs = buildJsonObject { put("op", "action"); put("ok", false); put("error", e.message ?: e.javaClass.simpleName) })
                return compensate(sagaId, version, steps, completed, current, step.id, e)
            }
        }
        current = persist(sagaId, version, completed, emptyList(), emptyList(), current, next = "__done__", phase = "done")
        return SagaResult(sagaId, completed.toList(), emptyList(), emptyList(), null, null)
    }

    /** 失败逆序回滚；每完成一笔补偿立即落盘（崩溃后可续跑回滚） */
    private suspend fun compensate(
        sagaId: String, version: Int, steps: List<SagaStep>,
        completed: MutableList<String>, current: GraphState,
        failedAt: String?, error: Throwable? = null,
        alreadyDone: MutableList<String> = mutableListOf(),   // 崩溃续跑：已补偿进度（断点续补偿）
    ): SagaResult {
        val compensated = mutableListOf<String>(); compensated.addAll(alreadyDone)
        val compFailed = mutableListOf<String>()
        val byId = steps.associateBy { it.id }
        var cur = current
        // 只补偿「已完成但尚未补偿」的步骤（崩溃续跑不重复补偿）
        val pending = completed.filter { it !in compensated }
        for (id in pending.reversed()) {
            val step = byId[id] ?: continue
            val ok = runCatching { step.compensation(cur) }.getOrDefault(false)
            if (ok) compensated.add(id) else compFailed.add(id)
            trace(sagaId).emit("saga_compensate", nodeId = id,
                attrs = buildJsonObject { put("ok", ok) })
            cur = persist(sagaId, version, completed, compensated.toList(), compFailed.toList(),
                cur, next = id, phase = "compensating")
        }
        // node=失败步骤：回滚后状态干净，迁移/恢复可从失败步直接重试（跨设备迁移协议依赖此指针）
        cur = persist(sagaId, version, emptyList(), emptyList(), emptyList(), cur,
            next = failedAt ?: "__rolledback__", phase = "rolled-back")
        return SagaResult(sagaId, emptyList(), compensated.toList(), compFailed.toList(), failedAt, error)
    }

    private fun persist(sagaId: String, version: Int, completed: List<String>,
                        compensatedDone: List<String>, compFailed: List<String>,
                        state: GraphState, next: String, phase: String): GraphState =
        state.set("state.$.saga", buildJsonObject {
            put("completedSteps", buildJsonArray { completed.forEach { add(JsonPrimitive(it)) } })
            put("compensatedDone", buildJsonArray { compensatedDone.forEach { add(JsonPrimitive(it)) } })
            put("compensationFailed", buildJsonArray { compFailed.forEach { add(JsonPrimitive(it)) } })
            put("phase", phase)
        }).also { cp.save(sagaId, version, next, it) }
}
