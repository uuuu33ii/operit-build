// OperitOrchestratorHost.kt —— 【集成变更】三期/四期引擎宿主侧门面（v1.11.0-engine-phase4）
// 职责：把 orchestrator-phase3/phase4 引擎接入宿主 App，对接面收敛为单一入口。
// 约束：
//  - 适配器层对接不变：仍复用二期三类 BindingAdapter（mcp / a2a / builtin），宿主只注入 AuthRefResolver
//    与内置工具注册表，不新增第四类协议，不改 DSL v0 冻结字段。
//  - DSL 契约与 x-* 扩展在宿主侧生效：图定义 JSON 中的 x-gray-* 扩展由 GrayReleaseEngine.fromGraphJson
//    解析（缺省 = 全量放行）；x-trace 由本门面解析（缺省 = 关闭 tracing，零开销）。
//  - 三期/四期引擎均为可选注入（tracer/gray 默认 null），旧行为零变化。
package dev.operit.orchestrator.host

import dev.operit.orchestrator.CheckpointManager
import dev.operit.orchestrator.GraphDef
import dev.operit.orchestrator.GraphNode
import dev.operit.orchestrator.GraphState
import dev.operit.orchestrator.binding.BindingAdapterFactory
import dev.operit.orchestrator.binding.BindingNode
import dev.operit.orchestrator.binding.BindingParser
import dev.operit.orchestrator.binding.AuthRefResolver
import dev.operit.orchestrator.binding.IterationBudget
import dev.operit.orchestrator.binding.OrchestratorV2
import dev.operit.orchestrator.phase3.CoordinatorNode
import dev.operit.orchestrator.phase3.MergeByKeyAggregator
import dev.operit.orchestrator.phase4.FileJsonlTraceSink
import dev.operit.orchestrator.phase4.GrayReleaseEngine
import dev.operit.orchestrator.phase4.GrayContext
import dev.operit.orchestrator.phase4.InMemoryTraceSink
import dev.operit.orchestrator.phase4.TraceSink
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull
import java.io.File

class OperitOrchestratorHost(
    private val auth: AuthRefResolver,
    private val builtinTools: Map<String, suspend (JsonObject) -> JsonElement> = emptyMap(),
    private val checkpointRoot: File,
    private val traceDir: File? = null,
) {
    private val budget = IterationBudget(graphMaxLoopPerNode = 10)
    private val factory = BindingAdapterFactory(auth, builtinTools, budget)

    /**
     * 宿主统一执行入口：输入 DSL v0 图定义 JSON（可含 x-gray / x-trace 扩展），执行并返回最终 state。
     * deviceId/versionTag 用于灰度准入决策。
     */
    suspend fun runGraph(
        graphJson: String,
        deviceId: String = "local-host",
        versionTag: String = "1.11.0-phase4",
        memorySink: InMemoryTraceSink? = null,
    ): GraphState = withContext(Dispatchers.IO) {
        val root = Json.parseToJsonElement(graphJson).jsonObject
        val graph = parseGraph(root)

        // x-trace 扩展（宿主侧可选）：{"x-trace":{"sink":"memory|jsonl","dir":"..."}}，缺省不启用
        val tracer: TraceSink? = memorySink
            ?: root["x-trace"]?.jsonObject?.let { t ->
                when (t["sink"]?.jsonPrimitive?.contentOrNull) {
                    "jsonl" -> FileJsonlTraceSink(File(t["dir"]?.jsonPrimitive?.contentOrNull ?: traceDir?.path ?: checkpointRoot.path, "trace.jsonl"))
                    "memory" -> InMemoryTraceSink()
                    else -> null
                }
            }

        // x-gray-* 扩展：由引擎侧解析（缺省返回 null = 全量放行）
        val gray = GrayReleaseEngine.fromGraphJson(root, tracer)

        val nodes = buildNodes(root, graph, tracer)
        val orchestrator = OrchestratorV2(
            graph = graph,
            nodes = nodes,
            cp = CheckpointManager(File(checkpointRoot, graph.graphId).apply { mkdirs() }, tracer = tracer),
            graphMaxLoopPerNode = graph.maxLoopPerNode,
            tracer = tracer,
            gray = gray,
        )
        orchestrator.run(grayCtx = GrayContext(deviceId, versionTag))
    }

    /** DSL v0 图 JSON → GraphDef（冻结字段直读；未知/扩展字段一律忽略，不抛错，契约零改动） */
    private fun parseGraph(root: JsonObject): GraphDef {
        val edges = root["edges"]?.jsonArray?.map { e ->
            val o = e.jsonObject
            GraphDef.Edge(
                o["from"]?.jsonPrimitive?.contentOrNull ?: "",
                o["to"]?.jsonPrimitive?.contentOrNull ?: "",
                o["when"]?.jsonPrimitive?.contentOrNull,
            )
        } ?: emptyList()
        return GraphDef(
            graphId = root["graphId"]?.jsonPrimitive?.contentOrNull ?: "unnamed",
            version = root["version"]?.jsonPrimitive?.intOrNull ?: 1,
            entry = root["entry"]?.jsonPrimitive?.contentOrNull ?: "",
            terminals = root["terminals"]?.jsonArray?.map { it.jsonPrimitive.content }?.toSet() ?: emptySet(),
            initialState = root["initialState"]?.jsonObject ?: JsonObject(emptyMap()),
            edges = edges,
            maxLoopPerNode = root["maxLoopPerNode"]?.jsonPrimitive?.intOrNull ?: 10,
            timeoutMs = root["timeoutMs"]?.jsonPrimitive?.intOrNull?.toLong() ?: 30_000L,
            retryMax = root["retryMax"]?.jsonPrimitive?.intOrNull ?: 3,
        )
    }

    /** 节点构造：binding 节点走 BindingParser（三类适配器，对接面不变）；
     *  subgraph 节点（type=subgraph）走三期 CoordinatorNode（指挥者+多工作者编排）。 */
    private fun buildNodes(root: JsonObject, graph: GraphDef, tracer: TraceSink?): Map<String, GraphNode> {
        val nodes = HashMap<String, GraphNode>()
        root["nodes"]?.jsonArray?.forEach { n ->
            val o = n.jsonObject
            val id = o["id"]?.jsonPrimitive?.contentOrNull ?: return@forEach
            nodes[id] = if (o["type"]?.jsonPrimitive?.contentOrNull == "subgraph") {
                CoordinatorNode(
                    id = id,
                    splitter = { _, _ -> emptyList() },  // 默认空拆分；宿主可经 hostConfig 覆盖
                    factory = { subtask ->
                        val subJson = subtask.jsonObject
                        val sub = parseGraph(subJson)
                        sub to buildNodes(subJson, sub, tracer)
                    },
                    aggregator = MergeByKeyAggregator(),
                    outputBindTo = "state.$.result",
                )
            } else {
                BindingNode(id, BindingParser.fromNodeJson(o), factory)
            }
        }
        return nodes
    }
}
