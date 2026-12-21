// Tracing.kt —— 四期①执行链路 tracing：结构化事件埋点 + 链路视图导出
// 契约零改动：全部以「可选注入」接入三期引擎（TraceSink 默认 null = 零开销零行为变化）。
// 事件类型（type 枚举，向下兼容追加）：
//   node_start / node_end / node_retry / compensate / checkpoint /
//   saga_step / saga_compensate / migrate / migrate_ack / sync /
//   gray_decision / gray_rollback / run_end
package dev.operit.orchestrator.phase4

import kotlinx.serialization.json.*
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong

// ---------- 结构化事件 ----------
data class TraceEvent(
    val traceId: String,
    val spanId: String,
    val parentSpanId: String?,          // 链路父子关系（子图/步骤嵌套用）
    val type: String,
    val nodeId: String?,
    val ts: Long,
    val durationMs: Long?,              // node_end / checkpoint 等带耗时；其余 null
    val attrs: JsonObject,
) {
    fun toJson(): JsonObject = buildJsonObject {
        put("traceId", traceId); put("spanId", spanId)
        parentSpanId?.let { put("parentSpanId", it) }
        put("type", type); nodeId?.let { put("nodeId", it) }
        put("ts", ts); durationMs?.let { put("durationMs", it) }
        put("attrs", attrs)
    }
}

// ---------- 埋点出口（fun interface，宿主可接文件/远端/内存任意实现） ----------
fun interface TraceSink { fun onEvent(e: TraceEvent) }

// ---------- 埋点上下文：一次 run() 一个 TraceContext，span 自增分配 ----------
class TraceContext(private val traceId: String, private val sink: TraceSink?) {
    private val seq = AtomicLong(0)
    val root: String get() = traceId

    fun emit(
        type: String, nodeId: String? = null, parentSpanId: String? = null,
        durationMs: Long? = null, attrs: JsonObject = JsonObject(emptyMap()),
    ): TraceEvent {
        val e = TraceEvent(
            traceId = traceId, spanId = "$traceId-${seq.incrementAndGet()}",
            parentSpanId = parentSpanId, type = type, nodeId = nodeId,
            ts = System.currentTimeMillis(), durationMs = durationMs, attrs = attrs,
        )
        sink?.onEvent(e)
        return e
    }

    companion object {
        // 【四期】按 graphId 稳定 traceId（进程内缓存）：同一图的所有事件归并到同一条 trace，
        // 避免跨毫秒时间戳漂移把一次 run 拆成多条 trace
        private val traceIds = java.util.concurrent.ConcurrentHashMap<String, String>()
        fun newTrace(graphId: String, sink: TraceSink?): TraceContext =
            TraceContext(traceIds.computeIfAbsent(graphId) { "$graphId@$it" }, sink)
    }
}

// ---------- 内存出口：单测/调试用，支持 JSONL 导出与链路视图 ----------
class InMemoryTraceSink : TraceSink {
    val events = CopyOnWriteArrayList<TraceEvent>()
    override fun onEvent(e: TraceEvent) { events.add(e) }

    /** JSONL 导出（每行一个事件，供下游解析/归档） */
    fun exportJsonl(): String = events.joinToString("\n") { it.toJson().toString() }

    /** 链路视图：按 traceId 聚合 → 每条 trace 内按 span 父子关系建树 + 扁平时间线 */
    fun exportLinkView(): JsonObject {
        val byTrace = events.groupBy { it.traceId }
        return buildJsonObject {
            byTrace.forEach { (tid, evs) ->
                put(tid, buildJsonObject {
                    // 时间线（按 ts 排序的扁平视图）
                    put("timeline", buildJsonArray {
                        evs.sortedBy { it.ts }.forEach { add(it.toJson()) }
                    })
                    // 链路树：spanId → children（无 parent 的为根）
                    val bySpan = evs.associateBy { it.spanId }
                    val children = evs.groupBy { it.parentSpanId }
                    fun nodeOf(e: TraceEvent): JsonObject = buildJsonObject {
                        put("spanId", e.spanId); put("type", e.type)
                        e.nodeId?.let { put("nodeId", it) }
                        e.durationMs?.let { put("durationMs", it) }
                        put("children", buildJsonArray {
                            (children[e.spanId] ?: emptyList()).forEach { add(nodeOf(it)) }
                        })
                    }
                    put("tree", buildJsonArray {
                        (children[null] ?: emptyList()).forEach { add(nodeOf(it)) }
                    })
                    // 事件计数摘要
                    put("summary", buildJsonObject {
                        evs.groupBy { it.type }.forEach { (t, list) -> put(t, list.size) }
                    })
                })
            }
        }
    }

    /** 按 type 过滤（trace → 事件列表），断言用 */
    fun byType(type: String): List<TraceEvent> = events.filter { it.type == type }
}

// ---------- 文件出口：JSONL 追加落盘（长期链路留存） ----------
class FileJsonlTraceSink(private val file: java.io.File) : TraceSink {
    private val lock = Any()
    override fun onEvent(e: TraceEvent) {
        synchronized(lock) { file.appendText(e.toJson().toString() + "\n") }
    }
}
