// OrchestratorV2.kt —— 二期执行器：一期骨架扩展 + 三类 binding 适配器接入 + 两个一期遗留项清偿
// 遗留项 1（save 记录 nextNode 指针）：快照 node 字段由「已执行节点」改为「下一待执行节点」，
//   resume 直接从快照节点续跑，前驱不重复执行（CheckpointManager.save 的 node 参数语义升级为 nextNode）。
// 遗留项 2（resume 无快照分支用 graph.initialState）：一期骨架 graphInitialState() 返回空对象占位，
//   本版 resumeAfterKill 无快照时严格回落 GraphDef.initialState（宿主注入的真实初始态）。
package dev.operit.orchestrator.binding

import dev.operit.orchestrator.CheckpointManager
import dev.operit.orchestrator.GraphDef
import dev.operit.orchestrator.GraphFatalException
import dev.operit.orchestrator.GraphNode
import dev.operit.orchestrator.GraphState
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.io.IOException
import java.net.http.HttpTimeoutException

class BindingNode(
    override val id: String,
    val binding: NodeBinding,
    private val factory: BindingAdapterFactory,
) : GraphNode {
    override suspend fun execute(input: GraphState): GraphState {
        val binder = OutputBinder(binding.outputBindTo, binding.outputMode)
        val result = factory.of(binding.protocol)
            .execute(binding, input.raw) { chunk -> binder.onChunk(chunk) { p, v -> input.set(p, v) } }
        binder.finalize { p, v -> input.set(p, v) }
        if (binding.outputBindTo == null && result !is JsonNull) return input
        return input
    }
    override fun isRetryable(err: Throwable): Boolean = when (err) {
        is SecretResolutionException -> false            // 密钥解析失败不可重试
        is HttpTimeoutException, is IOException -> true  // timeout/io → onRetryable 白名单
        else -> err.message?.contains("http 5") == true  // rpc 5xx
    }
    override suspend fun compensate(input: GraphState): Boolean = true   // v0：binding 节点无副作用补偿声明则空实现
}

class OrchestratorV2(
    val graph: GraphDef,
    private val nodes: Map<String, GraphNode>,
    private val cp: CheckpointManager,
    private val graphMaxLoopPerNode: Int = 10,
    private val scope: CoroutineScope = CoroutineScope(Dispatchers.Default + SupervisorJob()),
    // 【四期】可选注入：tracing 埋点出口 + 灰度放量门（默认 null = 零行为变化，契约零改动）
    private val tracer: dev.operit.orchestrator.phase4.TraceSink? = null,
    private val gray: dev.operit.orchestrator.phase4.GrayGate? = null,
) {
    suspend fun run(fromState: GraphState? = null, fromNode: String? = null,
                    grayCtx: dev.operit.orchestrator.phase4.GrayContext =
                        dev.operit.orchestrator.phase4.GrayContext("default", "0")): GraphState {
        // 【四期】灰度准入：拒绝即抛 GrayDeclinedException，交调用方路由到稳定版本，绝不半途执行
        gray?.let { g ->
            val d = g.admit(grayCtx)
            if (!d.admitted) throw dev.operit.orchestrator.phase4.GrayDeclinedException(d)
        }
        val tc = dev.operit.orchestrator.phase4.TraceContext.newTrace(graph.graphId, tracer)
        var state = fromState ?: GraphState(graph.initialState)
        var current: String = fromNode ?: graph.entry
        val visited = HashMap<String, Int>()
        while (current !in graph.terminals) {
            val node = nodes[current] ?: throw GraphFatalException(current, IllegalStateException("node missing"))
            val spanId = tc.emit("node_start", nodeId = current).spanId
            val t0 = System.nanoTime()
            state = try {
                executeWithRetry(node, state, tc, spanId).also {
                    tc.emit("node_end", nodeId = current, parentSpanId = spanId,
                            durationMs = (System.nanoTime() - t0) / 1_000_000,
                            attrs = buildJsonObject { put("ok", true) })
                    gray?.record(true)                       // 【四期】灰度采样（节点级成败）
                }
            } catch (e: Exception) {
                tc.emit("node_end", nodeId = current, parentSpanId = spanId,
                        durationMs = (System.nanoTime() - t0) / 1_000_000,
                        attrs = buildJsonObject { put("ok", false); put("error", e.message ?: e.javaClass.simpleName) })
                gray?.record(false)
                throw e
            }
            current = onNodeSuccess(current, state)      // ← 遗留项1：快照记录 nextNode 指针
            visited[current] = (visited[current] ?: 0) + 1
            check(visited[current]!! <= graphMaxLoopPerNode) { "loop limit exceeded at $current" }
        }
        tc.emit("run_end", attrs = buildJsonObject { put("terminals", "reached") })
        return state
    }

    /** 遗留项 1：每节点成功后先算 nextOf，再把「下一节点」写入快照（node 字段 = nextNode） */
    private suspend fun onNodeSuccess(nodeId: String, state: GraphState): String {
        val next = graph.nextOf(nodeId, state)
        cp.save(graph.graphId, graph.version, next, state)
        return next
    }

    private suspend fun executeWithRetry(node: GraphNode, state: GraphState,
                                         tc: dev.operit.orchestrator.phase4.TraceContext,
                                         parentSpanId: String): GraphState {
        // P1修复：超时/重试参数消费 DSL 节点字段（timeoutMs / retry.maxAttempts / retry.baseMs），不再硬编码
        val b = (node as? BindingNode)?.binding
        val timeoutMs = b?.timeoutMs ?: 30_000L
        val maxAttempts = b?.retryMaxAttempts ?: 3
        val baseMs = b?.retryBaseMs ?: 1_000L
        var attempt = 0
        var delayMs = baseMs
        while (true) {
            try {
                return withTimeout(timeoutMs) { node.execute(state) }
            } catch (e: Exception) {
                if (++attempt > maxAttempts || !node.isRetryable(e)) {
                    node.compensate(state)
                    tc.emit("compensate", nodeId = node.id, parentSpanId = parentSpanId,
                            attrs = buildJsonObject { put("node", node.id); put("fatal", true) })
                    throw GraphFatalException(node.id, e)
                }
                tc.emit("node_retry", nodeId = node.id, parentSpanId = parentSpanId,
                        attrs = buildJsonObject { put("attempt", attempt); put("delayMs", delayMs) })
                delay(delayMs); delayMs *= 2   // 指数退避（baseMs 来自 DSL）
            }
        }
    }
}

/** 遗留项 2：无快照分支严格使用 graph.initialState；有快照时 node 已是 nextNode 指针，直接续跑 */
suspend fun OrchestratorV2.resumeAfterKill(cp: CheckpointManager): GraphState {
    val snap = cp.load(graph.graphId)
        ?: return run(GraphState(graph.initialState), fromNode = graph.entry)   // fix：用真实 initialState
    return run(snap.second, snap.first)
}
