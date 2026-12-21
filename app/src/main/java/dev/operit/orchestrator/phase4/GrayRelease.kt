// GrayRelease.kt —— 四期②灰度放量策略常态化：分级放量 + 自动回退决策接入引擎
// DSL 契约零改动：灰度配置完全在引擎侧构造/或从图定义的 x-gray-* 扩展字段读取（可选，缺省=全量放行）。
// 放量维度：设备（deviceFilter 白名单）/ 版本（versionFilter）/ 流量比例（percent，按 deviceId 确定性分桶）。
// 自动回退：按节点执行成败采样，样本数达到 minSamples 且错误率超阈值 → 自动降级到上一放量阶段（gray_rollback 事件）。
package dev.operit.orchestrator.phase4

import kotlinx.serialization.json.*

// ---------- 灰度上下文 / 决策结果 ----------
data class GrayContext(val deviceId: String, val appVersion: String)

data class GrayDecision(
    val admitted: Boolean,
    val stageIndex: Int,
    val percent: Int,
    val reason: String,
    val rolledBack: Boolean = false,   // 本次决策发生时是否处于回退后状态
)

class GrayDeclinedException(val decision: GrayDecision) :
    IllegalStateException("gray declined: ${decision.reason}")

// ---------- 引擎接入点（OrchestratorV2 只依赖此接口） ----------
interface GrayGate {
    fun admit(ctx: GrayContext): GrayDecision
    fun record(success: Boolean)
}

// ---------- 放量阶段定义 ----------
data class GrayStage(
    val percent: Int,                          // 放量比例 0~100（按 deviceId 确定性分桶）
    val deviceFilter: Set<String>? = null,     // 设备白名单（null=不限）
    val versionFilter: Set<String>? = null,    // 版本白名单（null=不限）
)

class GrayReleaseEngine(
    private val graphId: String,
    private val version: Int,
    private val stages: List<GrayStage>,
    private val minSamples: Int = 20,          // 回退判定的最小样本数（防误杀）
    private val maxErrorRate: Double = 0.05,   // 错误率阈值（超过即自动回退）
    private val tracer: TraceSink? = null,     // gray_decision / gray_rollback 事件
) : GrayGate {
    private var stageIdx = 0
    private var rolledBack = false
    private val okCount = java.util.concurrent.atomic.AtomicInteger()
    private val errCount = java.util.concurrent.atomic.AtomicInteger()

    val currentStageIndex: Int get() = stageIdx
    val currentPercent: Int get() = stages[stageIdx].percent
    val isRolledBack: Boolean get() = rolledBack
    val totalSamples: Int get() = okCount.get() + errCount.get()

    /** 确定性分桶：同一设备永远落同一桶（哈希取模），放量结果可复现、可审计 */
    fun bucketOf(deviceId: String): Int = Math.floorMod(deviceId.hashCode(), 100)

    override fun admit(ctx: GrayContext): GrayDecision {
        val st = stages[stageIdx]
        if (st.deviceFilter != null && ctx.deviceId !in st.deviceFilter)
            return declined("device ${ctx.deviceId} not in gray device set")
        if (st.versionFilter != null && ctx.appVersion !in st.versionFilter)
            return declined("version ${ctx.appVersion} not in gray version set")
        val admitted = bucketOf(ctx.deviceId) < st.percent
        TraceContext.newTrace(graphId, tracer).emit("gray_decision", attrs = buildJsonObject {
            put("graphId", graphId); put("version", version)
            put("deviceId", ctx.deviceId); put("appVersion", ctx.appVersion)
            put("stage", stageIdx); put("percent", st.percent)
            put("bucket", bucketOf(ctx.deviceId)); put("admitted", admitted)
            put("rolledBack", rolledBack)
        })
        return GrayDecision(admitted, stageIdx, st.percent, "bucket=${bucketOf(ctx.deviceId)}<percent=${st.percent}", rolledBack)
    }

    private fun declined(reason: String): GrayDecision {
        TraceContext.newTrace(graphId, tracer).emit("gray_decision", attrs = buildJsonObject {
            put("graphId", graphId); put("version", version)
            put("admitted", false); put("reason", reason); put("rolledBack", rolledBack)
        })
        return GrayDecision(false, stageIdx, stages[stageIdx].percent, reason, rolledBack)
    }

    override fun record(success: Boolean) {
        if (success) okCount.incrementAndGet() else errCount.incrementAndGet()
        if (shouldRollback()) rollback("errorRate=${"%.3f".format(errorRate())} > maxErrorRate=$maxErrorRate")
    }

    fun errorRate(): Double {
        val total = totalSamples
        if (total == 0) return 0.0
        return errCount.get().toDouble() / total
    }

    /** 回退判定：样本足够且错误率超阈值 */
    fun shouldRollback(): Boolean =
        stageIdx > 0 && totalSamples >= minSamples && errorRate() > maxErrorRate

    /** 自动回退：降一级放量比例，清零采样（重新观察），登记回退态 */
    fun rollback(reason: String): Boolean {
        if (stageIdx <= 0) return false
        stageIdx--
        rolledBack = true
        okCount.set(0); errCount.set(0)
        TraceContext.newTrace(graphId, tracer).emit("gray_rollback", attrs = buildJsonObject {
            put("graphId", graphId); put("version", version)
            put("fromStage", stageIdx + 1); put("toStage", stageIdx)
            put("toPercent", stages[stageIdx].percent); put("reason", reason)
        })
        return true
    }

    /** 手动晋级（验证通过后推到下一放量阶段） */
    fun escalate(): Boolean {
        if (stageIdx >= stages.size - 1) return false
        stageIdx++
        okCount.set(0); errCount.set(0)
        return true
    }

    companion object {
        /** 从图定义 JSON 的 x-gray-* 扩展字段解析（契约零改动：可选字段，缺省返回 null=全量放行） */
        fun fromGraphJson(graphObj: JsonObject, tracer: TraceSink? = null): GrayReleaseEngine? {
            val gray = graphObj["x-gray"]?.jsonObject ?: return null
            val stages = (gray["stages"]?.jsonArray ?: return null).map { s ->
                val o = s.jsonObject
                GrayStage(
                    percent = o["percent"]?.jsonPrimitive?.intOrNull ?: 100,
                    deviceFilter = o["x-gray-devices"]?.jsonArray?.map { it.jsonPrimitive.content }?.toSet(),
                    versionFilter = o["x-gray-versions"]?.jsonArray?.map { it.jsonPrimitive.content }?.toSet(),
                )
            }
            if (stages.isEmpty()) return null
            return GrayReleaseEngine(
                graphId = graphObj["graphId"]?.jsonPrimitive?.content ?: "unknown",
                version = graphObj["version"]?.jsonPrimitive?.intOrNull ?: 1,
                stages = stages,
                minSamples = gray["x-gray-minSamples"]?.jsonPrimitive?.intOrNull ?: 20,
                maxErrorRate = gray["x-gray-maxErrorRate"]?.jsonPrimitive?.doubleOrNull ?: 0.05,
                tracer = tracer,
            )
        }
    }
}
