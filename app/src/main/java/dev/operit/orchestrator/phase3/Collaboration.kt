// Collaboration.kt —— 三期②多级协作：指挥者 + 多工作者编排（任务拆分、子图嵌套、汇总聚合）
// 契约复用：
//  - 工作者子图 = 完整复用二期 OrchestratorV2 + GraphDef（嵌套执行器与外层同一实现，真正多级嵌套）；
//  - 指挥者节点实现一期冻结的 GraphNode 接口，可无缝嵌入外层图（type=subgraph，params 放任务拆分配置）；
//  - 聚合结果按 v0 契约经 output.bindTo 写回父图 state（mode=final）。
// 预算复用：子图节点级 maxIterations 与图级 maxLoopPerNode 交集逻辑已在一二期 Budget 内生效，此处不重复实现。
package dev.operit.orchestrator.phase3

import dev.operit.orchestrator.CheckpointManager
import dev.operit.orchestrator.GraphDef
import dev.operit.orchestrator.GraphFatalException
import dev.operit.orchestrator.GraphNode
import dev.operit.orchestrator.GraphState
import dev.operit.orchestrator.binding.OrchestratorV2
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.serialization.json.*
import java.io.File

// ---------- 任务拆分：指挥者把任务切成 N 个子任务（子任务 = 一份子图 + 节点实现） ----------
fun interface TaskSplitter {
    /** 返回子任务列表；每项为子任务描述（JSON），由 SubgraphFactory 映射为嵌套子图 */
    fun split(task: JsonObject, state: GraphState): List<JsonElement>
}

fun interface SubgraphFactory {
    /** 子任务 → (GraphDef, nodes)：子图由宿主注入，嵌套执行器复用 OrchestratorV2 */
    fun build(subtask: JsonElement): Pair<GraphDef, Map<String, GraphNode>>
}

// ---------- 汇总聚合：fanin 语义（默认合并器：按子任务 id 归并 JSON 对象/数组） ----------
fun interface Aggregator {
    fun aggregate(results: List<Pair<String, JsonElement>>): JsonElement
}

class MergeByKeyAggregator(private val keyPath: String? = null) : Aggregator {
    override fun aggregate(results: List<Pair<String, JsonElement>>): JsonElement =
        buildJsonObject {
            results.forEach { (id, r) ->
                val payload = if (keyPath != null)
                    (r as? JsonObject)?.get(keyPath) ?: r else r
                put(id, payload)
            }
        }
}

// ---------- 指挥者节点：拆分 → 并行/串行派发嵌套子图 → 聚合 → 绑定回父 state ----------
class CoordinatorNode(
    override val id: String,
    private val splitter: TaskSplitter,
    private val factory: SubgraphFactory,
    private val aggregator: Aggregator,
    private val outputBindTo: String,               // v0 契约 output.bindTo
    private val parallel: Boolean = true,
    private val cpRoot: File = File(System.getProperty("java.io.tmpdir"), "orchestrator-subgraphs"),
) : GraphNode {

    override suspend fun execute(input: GraphState): GraphState {
        val task = input.raw["task"]?.jsonObject ?: JsonObject(emptyMap())
        val subtasks = splitter.split(task, input)
        val results: List<Pair<String, JsonElement>> = coroutineScope {
            val deferred = subtasks.map { st ->
                async {
                    val (g, nodes) = factory.build(st)
                    val nestedCp = CheckpointManager(File(cpRoot, "${id}-${subId(st)}").apply { mkdirs() })
                    // 子图执行器 = 二期 OrchestratorV2（嵌套层级不限，内部含 retry/timeout/checkpoint 全套）
                    val subId = subId(st)
                    try {
                        subId to OrchestratorV2(g, nodes, nestedCp).run().raw as JsonElement
                    } catch (e: GraphFatalException) {
                        // 子图致命失败上抛为父图致命失败（指挥者不吞错，交上层重规划；子图已自行补偿/落盘）
                        throw GraphFatalException("$id/$subId", e)
                    }
                }
            }
            (if (parallel) deferred.awaitAll() else deferred.map { it.await() })
        }
        return input.set(outputBindTo, aggregator.aggregate(results))
    }

    override fun isRetryable(err: Throwable): Boolean = false   // 拆分/嵌套失败非瞬时错误，不可盲目重试
    override suspend fun compensate(input: GraphState): Boolean = true  // 子图各自已有 checkpoint + 补偿

    private fun subId(st: JsonElement): String =
        (st as? JsonObject)?.get("id")?.jsonPrimitive?.contentOrNull ?: st.toString().hashCode().toString()
}

// ---------- 便捷构造：线性工作者子图（多数拆分场景的子图就是一条 2~3 节点链） ----------
class LinearSubgraphFactory(
    private val perSubtask: (JsonElement) -> Pair<GraphDef, Map<String, GraphNode>>,
) : SubgraphFactory {
    override fun build(subtask: JsonElement) = perSubtask(subtask)
}
