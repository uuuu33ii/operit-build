// PerfBaseline.kt —— 四期③性能基准常态化：三条关键路径基准测试 + 回归阈值判定
// 关键路径：
//   1. engine-scheduling —— 引擎调度：OrchestratorV2 链式图节点调度吞吐（nodes/sec，越高越好）
//   2. checkpoint-persist —— CheckPoint 落盘：save+load 平均耗时（ms/op，越低越好）
//   3. migration-sync     —— 迁移同步：StateSync push（含 SHA-256 指纹计算+序列化+mock 传输）平均耗时（ms/op，越低越好）
// 回归判定：与基线文件比对，超出 maxRegressionRatio 即记违规项（CI 可作失败门禁）。
package dev.operit.orchestrator.phase4

import dev.operit.orchestrator.CheckpointManager
import dev.operit.orchestrator.GraphDef
import dev.operit.orchestrator.GraphNode
import dev.operit.orchestrator.GraphState
import dev.operit.orchestrator.binding.OrchestratorV2
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.*
import java.io.File

class PerfHarness {

    data class Entry(val path: String, val metric: String, val value: Double, val unit: String, val direction: String)

    class Report(val entries: List<Entry>, val ts: Long = System.currentTimeMillis()) {
        fun toJson(): JsonObject = buildJsonObject {
            put("ts", ts)
            put("entries", buildJsonArray {
                entries.forEach { e ->
                    add(buildJsonObject {
                        put("path", e.path); put("metric", e.metric)
                        put("value", e.value); put("unit", e.unit); put("direction", e.direction)
                    })
                }
            })
        }
        fun save(file: File) { file.writeText(toJson().toString()) }
    }

    /** 跑全部三条路径；默认规模可在单测里调小 */
    fun runAll(cpDir: File, nSchedule: Int = 300, nCp: Int = 200, nSync: Int = 200): Report {
        cpDir.mkdirs()   // 目录不存在时自动创建（CheckPoint 落盘前置）
        val entries = mutableListOf<Entry>()
        entries += benchmarkScheduling(nSchedule)
        entries += benchmarkCheckpoint(cpDir, nCp)
        entries += benchmarkMigrationSync(nSync)
        return Report(entries)
    }

    // ---- 路径 1：引擎调度吞吐（链式图 n 节点，OrchestratorV2 全调度管线：nextOf/retry 包裹/checkpoint 每节点落盘） ----
    fun benchmarkScheduling(nNodes: Int): Entry {
        val ids = (0 until nNodes).map { "n$it" }
        val graph = GraphDef(
            graphId = "perf-sched", version = 1, entry = ids.first(),
            terminals = setOf(ids.last()), initialState = JsonObject(emptyMap()),
            edges = ids.zip(ids.drop(1)).map { GraphDef.Edge(it.first, it.second, null) },
        )
        val nodes: Map<String, GraphNode> = ids.associateWith { id ->
            object : GraphNode {
                override val id = id
                override suspend fun execute(s: GraphState) = s.set("state.$.last", JsonPrimitive(id))
                override fun isRetryable(err: Throwable) = false
                override suspend fun compensate(s: GraphState) = true
            }
        }
        val cp = CheckpointManager(cpDir())
        val start = System.nanoTime()
        runBlocking { OrchestratorV2(graph, nodes, cp).run() }
        val sec = (System.nanoTime() - start) / 1e9
        return Entry("engine-scheduling", "throughput", nNodes / sec, "nodes_per_sec", "higher_better")
    }

    // ---- 路径 2：CheckPoint 落盘 save+load 平均耗时（FileChannel+force 原子写为成本主体） ----
    fun benchmarkCheckpoint(cpDir: File, nOps: Int): Entry {
        val cp = CheckpointManager(cpDir)
        val state = buildJsonObject {
            put("payload", buildJsonArray { repeat(16) { i -> add(JsonPrimitive("chunk-$i".repeat(8))) } })
        }
        val start = System.nanoTime()
        repeat(nOps) { i ->
            cp.save("perf-cp", 1, "n$i", GraphState(state))
            cp.load("perf-cp")
        }
        val ms = (System.nanoTime() - start) / 1e6 / nOps
        return Entry("checkpoint-persist", "latency", ms, "ms_per_save_load", "lower_better")
    }

    // ---- 路径 3：迁移同步（StateSync.push：SHA-256 指纹 + 判重 + 序列化 + mock 传输） ----
    fun benchmarkMigrationSync(nOps: Int): Entry {
        val transport = PerfMockTransport()
        val sync = dev.operit.orchestrator.phase3.StateSync(transport)
        val state = buildJsonObject {
            put("state", buildJsonObject { put("data", buildJsonArray { repeat(32) { i -> add(JsonPrimitive("sync-$i".repeat(8))) } }) })
        }
        var pushed = 0
        val start = System.nanoTime()
        runBlocking {
            repeat(nOps) { i ->
                // 每 2 次换一次内容（保证指纹判重路径也被覆盖）
                val s: GraphState = if (i % 2 == 0)
                    GraphState(state)
                else
                    GraphState(buildJsonObject {
                        put("state", buildJsonObject { put("data", buildJsonArray { repeat(32) { j -> add(JsonPrimitive("sync-$i-$j".repeat(8))) } }) })
                    })
                if (sync.push("device-a", "perf-sync-$i", s)) pushed++
            }
        }
        val ms = (System.nanoTime() - start) / 1e6 / nOps
        return Entry("migration-sync", "latency", ms, "ms_per_push", "lower_better")
    }

    private fun cpDir(): File = File(System.getProperty("java.io.tmpdir"), "perf-cp-${System.nanoTime()}").apply { mkdirs() }
}

private class PerfMockTransport : dev.operit.orchestrator.phase3.DeviceTransport {
    override suspend fun send(deviceId: String, payload: JsonObject): JsonObject =
        buildJsonObject { put("ok", JsonPrimitive(true)) }
    override suspend fun pull(deviceId: String, sagaId: String): JsonObject? = null
}

// ---------- 回归阈值判定：与基线文件比对，违规项列表（空=通过） ----------
object RegressionChecker {
    data class BaselineEntry(val path: String, val metric: String, val value: Double, val direction: String)

    fun loadBaseline(file: File): List<BaselineEntry> =
        Json.parseToJsonElement(file.readText()).jsonObject["entries"]!!.jsonArray.map { e ->
            val o = e.jsonObject
            BaselineEntry(
                o["path"]!!.jsonPrimitive.content, o["metric"]!!.jsonPrimitive.content,
                o["value"]!!.jsonPrimitive.double, o["direction"]?.jsonPrimitive?.contentOrNull ?: "lower_better",
            )
        }

    /**
     * 判定：lower_better → current > baseline*ratio 违规；higher_better → current < baseline/ratio 违规。
     * 缺失的基线条目忽略（新增指标不阻断）。
     */
    fun check(report: PerfHarness.Report, baselineFile: File, maxRegressionRatio: Double = 1.5): List<String> {
        val base = loadBaseline(baselineFile).associateBy { "${it.path}/${it.metric}" }
        val violations = mutableListOf<String>()
        report.entries.forEach { e ->
            val b = base["${e.path}/${e.metric}"] ?: return@forEach
            val bad = if (b.direction == "higher_better") e.value < b.value / maxRegressionRatio
                      else e.value > b.value * maxRegressionRatio
            if (bad) violations.add(
                "${e.path}/${e.metric} regression: current=${"%.3f".format(e.value)} baseline=${"%.3f".format(b.value)} (ratio limit=$maxRegressionRatio)"
            )
        }
        return violations
    }
}
