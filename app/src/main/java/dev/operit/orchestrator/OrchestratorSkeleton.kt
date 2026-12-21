// Orchestrator 引擎骨架 v0（返工版）—— 已按阿信会签审查 1-5 项修复：
// 1) checkpoint FileChannel+force(true)+rename 返回值检查；2) 3 份序号快照轮转；
// 3) load 返回 (node,state) 支持断点续跑；4) 致命失败显式 abort 交上层重规划；
// 5) 路径解析 drop(2) + SHA-256 指纹。附：超时阻塞 IO 风险已登记边界清单 B11。
package dev.operit.orchestrator

import kotlinx.coroutines.*
import kotlinx.serialization.json.*
import java.io.File
import java.io.RandomAccessFile
import java.nio.channels.FileChannel
import java.security.MessageDigest

// ---------- 状态容器：逐字写回保证（G3） ----------
class GraphState(private val backing: JsonObject) {
    val raw: JsonObject get() = backing
    // 路径约定 "state.a.b"：drop(2) 跳过前缀 state. 与根占位 $（fix #5）
    private val keysOf: (String) -> List<String> = { p -> p.split(".").drop(2) }
    fun get(path: String): JsonElement {
        var acc: JsonElement = backing
        for (k in keysOf(path)) acc = (acc as? JsonObject)?.get(k) ?: JsonNull
        return acc
    }
    fun set(path: String, value: JsonElement): GraphState {
        val keys = keysOf(path).toMutableList()
        val out = buildJsonObject { deepSet(backing, keys, value) }
        return GraphState(out)
    }
    // 【三期修复】deepSet 原实现只 put 目标路径键、未拷贝 obj 其余键 → 每次 set 都把兄弟键整体丢弃
    // （根级被清空重建，多字段 state 互相覆盖）。修复：先拷贝 obj 现有键再沿路径写入。
    private fun JsonObjectBuilder.deepSet(obj: JsonObject, keys: MutableList<String>, value: JsonElement) {
        val k = keys.removeAt(0)
        obj.forEach { (ek, ev) -> if (ek != k) put(ek, ev) }   // 保留兄弟键
        if (keys.isEmpty()) put(k, value)
        else put(k, buildJsonObject { deepSet(obj[k]?.jsonObject ?: JsonObject(emptyMap()), keys, value) })
    }
    fun fingerprint(): String =   // SHA-256 指纹（fix #5：hashCode 碰撞风险）
        MessageDigest.getInstance("SHA-256").digest(raw.toString().toByteArray())
            .joinToString("") { "%02x".format(it) }
}

// ---------- 节点接口契约（一期冻结，热改不碎的前提） ----------
interface GraphNode {
    val id: String
    suspend fun execute(input: GraphState): GraphState
    fun isRetryable(err: Throwable): Boolean
    suspend fun compensate(input: GraphState): Boolean
}

// ---------- 致命失败：显式 abort（fix #4），交 Supervisor 层重规划 ----------
class GraphFatalException(val nodeId: String, cause: Throwable) : IllegalStateException("fatal at $nodeId", cause)

// ---------- Checkpoint 管理器（G8/G9）：FileChannel+force 原子写 + 3 份序号快照轮转 ----------
// 【四期】tracer 可选注入：save/load 发 checkpoint 结构化事件（默认 null = 零开销零行为变化）
class CheckpointManager(private val dir: File,
                        private val tracer: dev.operit.orchestrator.phase4.TraceSink? = null) {
    companion object { const val ROTATE = 3 }   // 保留最近 3 份（fix #2），损坏时可回退旧点
    // save 前置调用：快照完整记录恢复位置 (node, state)（fix #3）
    fun save(graphId: String, version: Int, node: String, state: GraphState) {
        val t0 = System.nanoTime()
        val snap = buildJsonObject {
            put("graphId", graphId); put("version", version); put("node", node)
            put("fingerprint", state.fingerprint()); put("state", state.raw)
            put("ts", System.currentTimeMillis())
        }
        val bytes = snap.toString().toByteArray()
        val seq = nextSeq(graphId)
        val tmp = File(dir, "$graphId.cp.$seq.tmp")
        RandomAccessFile(tmp, "rw").use { raf ->          // fix #1：FileChannel + force(true) 强制落盘
            raf.channel.truncate(0); raf.write(bytes)
            raf.channel.force(true)
        }
        val target = File(dir, "$graphId.cp.$seq")
        if (!tmp.renameTo(target)) {                      // fix #1：rename 返回值检查，失败即告警不留假快照
            tmp.delete(); throw IllegalStateException("checkpoint rename failed: seq=$seq")
        }
        // 轮转清理：只保留最近 ROTATE 份
        // 【三期修复】listSnaps 为降序（最新在前），dropLast 会误删最新快照、保留最旧 3 份；
        // 应 drop(ROTATE)：跳过最新 ROTATE 份、删除其余。该缺陷由三期 Saga 单测首次暴露。
        listSnaps(graphId).drop(ROTATE).forEach { it.delete() }
        // 【四期】checkpoint 埋点（save）
        dev.operit.orchestrator.phase4.TraceContext.newTrace(graphId, tracer).emit(
            "checkpoint", nodeId = node, durationMs = (System.nanoTime() - t0) / 1_000_000,
            attrs = buildJsonObject { put("op", "save"); put("graphId", graphId); put("version", version) },
        )
    }
    // 返回 (node, state)：resume 从该节点续跑，而非回 entry（fix #3）
    fun load(graphId: String): Pair<String, GraphState>? {
        val t0 = System.nanoTime()
        var hit: Pair<String, GraphState>? = null
        for (f in listSnaps(graphId)) {                   // 最新损坏自动回退旧序号快照
            val obj = runCatching { Json.parseToJsonElement(f.readText()).jsonObject }.getOrNull() ?: continue
            val state = obj["state"]?.jsonObject ?: continue
            val fp = obj["fingerprint"]?.jsonPrimitive?.content
            val actual = GraphState(state).fingerprint()
            if (fp != null && fp != actual) continue      // 校验和不一致 → 尝试更旧快照（G9）
            hit = (obj["node"]!!.jsonPrimitive.content) to GraphState(state)
            break
        }
        // 【四期】checkpoint 埋点（load，含 miss）
        dev.operit.orchestrator.phase4.TraceContext.newTrace(graphId, tracer).emit(
            "checkpoint", nodeId = hit?.first, durationMs = (System.nanoTime() - t0) / 1_000_000,
            attrs = buildJsonObject { put("op", "load"); put("graphId", graphId); put("hit", hit != null) },
        )
        return hit
    }
    private fun listSnaps(graphId: String): List<File> =
        dir.listFiles { f, n -> n.startsWith("$graphId.cp.") && !n.endsWith(".tmp") }
            ?.sortedByDescending { it.name.substringAfterLast(".") }.orEmpty()
    private fun nextSeq(graphId: String): Int = (listSnaps(graphId).firstOrNull()
        ?.name?.substringAfterLast(".")?.toIntOrNull() ?: 0) + 1
}

// ---------- 执行器：线性/分支/loop/subgraph + retry + 显式 abort ----------
class Orchestrator(
    val graph: GraphDef,
    private val nodes: Map<String, GraphNode>,
    private val cp: CheckpointManager,
    private val scope: CoroutineScope = CoroutineScope(Dispatchers.Default + SupervisorJob()),
) {
    suspend fun run(fromState: GraphState? = null, fromNode: String? = null): GraphState {
        var state: GraphState = fromState
            ?: cp.load(graph.graphId)?.let { (_, s) -> s }
            ?: GraphState(graph.initialState)
        var current: String = fromNode ?: graph.entry
        val visited = HashMap<String, Int>()   // loop 上限保护（G4 环防爆栈）
        while (current !in graph.terminals) {
            val node = nodes[current] ?: throw GraphFatalException(current, IllegalStateException("node missing"))
            state = executeWithRetry(node, state)
            cp.save(graph.graphId, graph.version, current, state)      // 每节点成功后落盘，轮转 3 份
            current = graph.nextOf(current, state)
            visited[current] = (visited[current] ?: 0) + 1
            check(visited[current]!! <= graph.maxLoopPerNode) { "loop limit exceeded at $current" }
        }
        return state
    }

    private suspend fun executeWithRetry(node: GraphNode, state: GraphState): GraphState {
        var attempt = 0; var delayMs = graph.retryBaseMs
        while (true) {
            try {
                return withTimeout(graph.timeoutMs) { node.execute(state) }   // 超时→kill-and-retry（协程取消；阻塞 IO 局限见 B11）
            } catch (e: Exception) {
                if (++attempt > graph.retryMax || !node.isRetryable(e)) {
                    node.compensate(state)                     // 补偿钩子（G6）
                    val restored = cp.load(graph.graphId)
                    // fix #4：显式 abort 抛出，绝不带着当前节点继续 nextOf（否则=跳过失败节点）
                    throw GraphFatalException(node.id, restored?.let { IllegalStateException("rolled back to ${it.first}") } ?: e)
                }
                delay(delayMs); delayMs *= 2   // 指数退避
            }
        }
    }
}

// ---------- 图定义（DSL v0 解析后的中间表示） ----------
class GraphDef(
    val graphId: String, val version: Int, val entry: String,
    val terminals: Set<String>, val initialState: JsonObject,
    private val edges: List<Edge>, val maxLoopPerNode: Int = 10,
    val timeoutMs: Long = 30_000, val retryMax: Int = 3, val retryBaseMs: Long = 1_000,
) {
    class Edge(val from: String, val to: String, val whenExpr: String?)
    fun nextOf(nodeId: String, state: GraphState): String =
        edges.firstOrNull { it.from == nodeId && (it.whenExpr == null || eval(it.whenExpr, state)) }?.to
            ?: throw IllegalStateException("no outgoing edge from $nodeId")
    private fun eval(expr: String, s: GraphState): Boolean =
        expr.contains("==") && runCatching {
            val (l, r) = expr.split("==").map { it.trim() }
            s.get(l).toString().trim('"') == r.trim('"')
        }.getOrDefault(false)
}

// ---------- 恢复入口：watchdog 拉起后从 (node,state) 断点续跑（G8，衔接 08_proot_guard） ----------
suspend fun Orchestrator.resumeAfterKill(cp: CheckpointManager): GraphState {
    val (node, state) = cp.load(graph.graphId)
        ?: return run(GraphState(graph.initialState))           // 无快照 → 从头执行（真实初始态）
    return run(state, node)
}
