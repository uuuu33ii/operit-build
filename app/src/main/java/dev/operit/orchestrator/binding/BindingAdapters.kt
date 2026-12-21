// BindingAdapters.kt —— 二期三类 binding 适配器（DSL v0 §3 binding 区：protocol = a2a | mcp | builtin）
// 契约要点落地：
//  1) params 为参数位：MCP 用 toolName/serverRef，A2A 用 skillId，builtin 用 toolName；args 支持 "${state.x.y}" 插值；
//  2) output.mode 语义：final=一次性绑定；stream=流式增量写 state.<bindTo>（追加数组），每 chunk 落一次 state；
//  3) 节点级 maxIterations 仅作用于 builtin 工具循环（agentic loop），与图级 maxLoopPerNode 取交集（见 Budget.kt）；
//  4) authRef 一律经 AuthRefResolver 解析，适配器内不落明文。
package dev.operit.orchestrator.binding

import kotlinx.coroutines.*
import kotlinx.serialization.json.*
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.net.URI
import java.util.concurrent.TimeUnit

// ---------- 公共：节点 binding 描述（从 DSL Node 提取，字段名与 v0 契约一致） ----------
data class NodeBinding(
    val protocol: String,          // a2a | mcp | builtin
    val endpoint: String?,         // MCP 为 mcp://server；A2A 为 agentUrl；builtin 可省略
    val authRef: String?,
    val params: JsonObject,        // toolName / serverRef / skillId / args
    val outputBindTo: String?,     // state.$.xxx
    val outputMode: String,        // final | stream
    val inputRef: String?,         // input.$ref
    val maxIterations: Int = 8,    // 节点级迭代预算（★ 与图级 maxLoopPerNode 取交集）
    val timeoutMs: Long = 30_000L, // 节点级超时（P1修复：执行器消费 DSL 字段，不再硬编码）
    val retryMaxAttempts: Int = 3, // 节点级重试上限（DSL retry.maxAttempts）
    val retryBaseMs: Long = 1_000L,// 节点级指数退避基数（DSL retry.baseMs）
)

// ---------- 公共：state 路径插值 "${state.a.b}" ----------
class StateInterpolator(private val state: JsonObject) {
    private fun lookup(path: String): JsonElement {
        val keys = path.removePrefix("state.").removePrefix("$.").split('.').filter { it.isNotBlank() }
        return keys.fold(Json.parseToJsonElement(state.toString()) as JsonElement) { acc, k ->
            (acc as? JsonObject)?.get(k) ?: JsonNull
        }
    }
    fun render(v: JsonElement): JsonElement = when {
        v is JsonPrimitive && v.isString -> {
            val m = Regex("^\\$\\{\\s*(state\\.[^}]+)\\s*}$").find(v.content)
            if (m != null) lookup(m.groupValues[1]) else v
        }
        v is JsonObject -> buildJsonObject { v.forEach { (k, e) -> put(k, render(e)) } }
        v is JsonArray -> buildJsonArray { v.forEach { add(render(it)) } }
        else -> v
    }
}

// ---------- 公共：输出绑定（final / stream 两态，mode 语义唯一实现点） ----------
class OutputBinder(private val outputBindTo: String?, private val mode: String) {
    private val buffer = mutableListOf<JsonElement>()
    private fun snapshot(): JsonElement = if (buffer.size == 1 && mode == "final") buffer[0]
        else buildJsonArray { buffer.forEach { add(it) } }

    /** stream 模式：每个 chunk 到达即把「累积全量数组」写回 bindTo（增量绑定 = 追加语义）；final 模式仅暂存 */
    fun onChunk(chunk: JsonElement, applyState: (path: String, value: JsonElement) -> Unit) {
        if (outputBindTo == null) return
        buffer.add(chunk)
        if (mode == "stream") {
            applyState(outputBindTo, snapshot())
        }
    }

    /** final 模式：节点执行结束一次性绑定 */
    fun finalize(applyState: (path: String, value: JsonElement) -> Unit) {
        if (outputBindTo == null) return
        val value: JsonElement = snapshot()
        applyState(outputBindTo, value)
    }
}

// ---------- 适配器统一接口 ----------
interface BindingAdapter {
    val protocol: String
    suspend fun execute(binding: NodeBinding, state: JsonObject, emit: (JsonElement) -> Unit): JsonElement
}

// ---------- ① MCP 适配器：JSON-RPC 2.0 over HTTP（tools/call），streaming 走 SSE chunks ----------
class McpBindingAdapter(private val auth: AuthRefResolver) : BindingAdapter {
    override val protocol = "mcp"
    private val http = OkHttpClient.Builder().connectTimeout(5, TimeUnit.SECONDS).build()

    override suspend fun execute(binding: NodeBinding, state: JsonObject, emit: (JsonElement) -> Unit): JsonElement {
        val toolName = binding.params["toolName"]?.jsonPrimitive?.content
            ?: throw IllegalArgumentException("MCP binding missing params.toolName")
        val serverUri = URI(binding.endpoint ?: binding.params["serverRef"]?.jsonPrimitive?.content
            ?: throw IllegalArgumentException("MCP binding missing endpoint/serverRef"))
        val args = StateInterpolator(state).render(binding.params["args"] ?: JsonObject(emptyMap()))
        val headers = mutableMapOf("Content-Type" to "application/json", "Accept" to "text/event-stream, application/json")
        auth.resolve(binding.authRef)?.let { headers["Authorization"] = "Bearer $it" }   // 密钥库对接点

        val req = buildJsonObject {
            put("jsonrpc", "2.0"); put("id", System.nanoTime()); put("method", "tools/call")
            put("params", buildJsonObject {
                put("name", toolName)
                put("arguments", args)
            })
        }
        val httpReq = Request.Builder()
            .url(serverUri.toString())
            .post(req.toString().toRequestBody("application/json".toMediaType()))
            .apply { headers.forEach { (k, v) -> header(k, v) } }
            .build()
        val resp = withContext(Dispatchers.IO) { http.newCall(httpReq).execute() }
        resp.use { r ->
            check(r.code in 200..299) { "MCP http ${r.code}" }

            // SSE 响应 → 逐 chunk emit（output.mode=stream 增量绑定）；普通 JSON → 单 chunk
            val bodyStr = r.body!!.string()
            val ct = r.header("content-type") ?: ""
            if (ct.contains("text/event-stream")) {
                bodyStr.split("\n\n").forEach { block ->
                    Regex("data: (.+)").find(block)?.groupValues?.get(1)?.trim()?.let { line ->
                        runCatching { Json.parseToJsonElement(line) }.getOrNull()?.let { chunk ->
                            val payload = chunk.jsonObject["params"]?.jsonObject?.get("partial")
                                ?: chunk.jsonObject["result"] ?: chunk
                            emit(payload)
                        }
                    }
                }
            } else {
                emit(bodyStr.let { runCatching { Json.parseToJsonElement(it) }.getOrDefault(JsonPrimitive(it)) })
            }
        }
        return JsonNull   // 结果经 OutputBinder 绑定，此处返回占位
    }
}

// ---------- ② A2A 适配器：agentUrl + skillId，message/send（流式经 SSE） ----------
class A2aBindingAdapter(private val auth: AuthRefResolver) : BindingAdapter {
    override val protocol = "a2a"
    private val http = OkHttpClient.Builder().connectTimeout(5, TimeUnit.SECONDS).build()

    override suspend fun execute(binding: NodeBinding, state: JsonObject, emit: (JsonElement) -> Unit): JsonElement {
        val skillId = binding.params["skillId"]?.jsonPrimitive?.content
            ?: throw IllegalArgumentException("A2A binding missing params.skillId")
        val agentUrl = URI(binding.endpoint ?: throw IllegalArgumentException("A2A binding missing binding.endpoint(agentUrl)"))
        val message = StateInterpolator(state).render(binding.params["args"] ?: JsonObject(emptyMap()))
        val headers = mutableMapOf("Content-Type" to "application/json", "Accept" to "text/event-stream, application/json")
        auth.resolve(binding.authRef)?.let { headers["Authorization"] = "Bearer $it" }

        val req = buildJsonObject {
            put("jsonrpc", "2.0"); put("id", System.nanoTime()); put("method", "message/send")
            put("params", buildJsonObject {
                put("skillId", skillId)
                put("message", buildJsonObject {
                    put("role", "user")
                    put("parts", buildJsonArray { add(buildJsonObject { put("type", "data"); put("data", message) }) })
                })
            })
        }
        val httpReq = Request.Builder()
            .url(agentUrl.toString())
            .post(req.toString().toRequestBody("application/json".toMediaType()))
            .apply { headers.forEach { (k, v) -> header(k, v) } }
            .build()
        val resp = withContext(Dispatchers.IO) { http.newCall(httpReq).execute() }
        resp.use { r ->
            check(r.code in 200..299) { "A2A http ${r.code}" }
            // 与 MCP 同构：SSE 流式逐块 emit，否则整体 emit
            val bodyStr = r.body!!.string()
            val ct = r.header("content-type") ?: ""
            if (ct.contains("text/event-stream")) {
                bodyStr.split("\n\n").forEach { block ->
                    Regex("data: (.+)").find(block)?.groupValues?.get(1)?.trim()?.let { line ->
                        runCatching { Json.parseToJsonElement(line) }.getOrNull()?.let(emit)
                    }
                }
            } else {
                emit(bodyStr.let { runCatching { Json.parseToJsonElement(it) }.getOrDefault(JsonPrimitive(it)) })
            }
        }
        return JsonNull
    }
}

// ---------- ③ 内置工具循环适配器：agentic loop，节点级 maxIterations 交集控制在此生效 ----------
class BuiltinToolLoopAdapter(
    private val tools: Map<String, suspend (JsonObject) -> JsonElement>,  // 内置工具注册表：toolName -> impl
    private val budget: IterationBudget,
) : BindingAdapter {
    override val protocol = "builtin"

    override suspend fun execute(binding: NodeBinding, state: JsonObject, emit: (JsonElement) -> Unit): JsonElement {
        val toolName = binding.params["toolName"]?.jsonPrimitive?.content
            ?: throw IllegalArgumentException("builtin binding missing params.toolName")
        val impl = tools[toolName] ?: throw IllegalArgumentException("builtin tool not registered: $toolName")
        val interp = StateInterpolator(state)
        val cap = budget.effectiveMaxIterations(binding.maxIterations)      // min(node.maxIterations, graph.maxLoopPerNode)【D2修复】

        var observations = mutableListOf<JsonElement>()
        var iteration = 0
        var nextArgs: JsonObject = interp.render(binding.params["args"] ?: JsonObject(emptyMap())).jsonObject
        while (iteration < cap) {
            iteration++
            val out = impl(nextArgs)
            observations.add(out)
            emit(out)                                          // 每轮结果 emit（stream 增量绑定）
            // 工具返回 {"done": true} 或 {"nextArgs": {...}} 决定继续/终止；无 nextArgs 视为完成
            val obj = out as? JsonObject ?: break
            if (obj["done"]?.jsonPrimitive?.booleanOrNull == true) break
            nextArgs = (obj["nextArgs"] as? JsonObject)?.let { interp.render(it).jsonObject } ?: break
        }
        check(iteration <= cap) { "builtin loop exceeded budget at ${binding.params["toolName"]}" }
        return buildJsonArray { observations.forEach { add(it) } }
    }
}

// ---------- 工厂：按 binding.protocol 分发（type 不扩枚举，靠 binding 区分形态） ----------
class BindingAdapterFactory(
    auth: AuthRefResolver,
    builtinTools: Map<String, suspend (JsonObject) -> JsonElement> = emptyMap(),
    budget: IterationBudget,
) {
    private val adapters: Map<String, BindingAdapter> = mapOf(
        "mcp" to McpBindingAdapter(auth),
        "a2a" to A2aBindingAdapter(auth),
        "builtin" to BuiltinToolLoopAdapter(builtinTools, budget),
    )
    fun of(protocol: String): BindingAdapter =
        adapters[protocol] ?: throw IllegalArgumentException("unknown binding.protocol: $protocol")
}
