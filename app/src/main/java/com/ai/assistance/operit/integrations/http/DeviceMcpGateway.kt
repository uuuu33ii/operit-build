package com.ai.assistance.operit.integrations.http

import android.content.Context
import com.ai.assistance.operit.core.tools.AIToolHandler
import com.ai.assistance.operit.data.model.AITool
import com.ai.assistance.operit.data.model.ToolParameter
import com.ai.assistance.operit.util.AppLogger
import java.util.concurrent.atomic.AtomicLong
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive

/**
 * 设备能力 MCP 网关：将 Operit 的设备端工具（AIToolHandler）以 MCP (JSON-RPC 2.0) 形式
 * 通过 HTTP 对外暴露，供外部 AI 客户端调用。
 *
 * 支持的方法：
 *  - initialize            → 返回 serverInfo / capabilities
 *  - notifications 事件    → 静默接受
 *  - tools/list            → 返回白名单内工具及其 JSON Schema
 *  - tools/call            → 执行设备端工具并返回 { content: [...] }
 *
 * 该网关本身不监听端口，由 ExternalChatHttpServer 挂载到 /api/mcp 路由复用同一端口与鉴权。
 */
class DeviceMcpGateway(private val appContext: Context) {

    /** 对外暴露的工具白名单，防止任意 AITool 透传造成越权 */
    private val toolWhitelist: Set<String> = DEFAULT_TOOL_WHITELIST

    private val toolHandler by lazy { AIToolHandler.getInstance(appContext) }
    private val requestCounter = AtomicLong(0)

    private val json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
    }

    @Serializable
    private data class ToolDescription(
        val name: String,
        val title: String,
        val description: String,
        val inputSchema: JsonObject
    )

    /**
     * 处理一条 MCP JSON-RPC 请求，返回响应 JSON 字符串（notification 返回 null）。
     * 抛出的异常会被封装为 JSON-RPC error 返回。
     */
    fun handleRpcRequest(rawBody: String): String? {
        val request = try {
            json.parseToJsonElement(rawBody).jsonObject
        } catch (e: Exception) {
            return rpcError(JsonNull, -32700, "Parse error: ${e.message}")
        }

        val id = request["id"] ?: JsonNull
        val method = request["method"]?.jsonPrimitive?.contentOrNull
            ?: return rpcError(id, -32600, "Invalid Request: missing method")

        if (method.startsWith("notifications/")) {
            return null
        }

        val params = request["params"] as? JsonObject ?: JsonObject(emptyMap())

        return try {
            when (method) {
                "initialize" -> json.encodeToString(
                    buildObject(
                        "jsonrpc" to JsonPrimitive("2.0"),
                        "id" to id,
                        "result" to buildObject(
                            "protocolVersion" to JsonPrimitive("2024-11-05"),
                            "capabilities" to buildObject("tools" to buildObject()),
                            "serverInfo" to buildObject(
                                "name" to JsonPrimitive("operit-device-mcp"),
                                "version" to JsonPrimitive("1.0.0")
                            )
                        )
                    )
                )
                "ping" -> json.encodeToString(
                    buildObject("jsonrpc" to JsonPrimitive("2.0"), "id" to id, "result" to buildObject())
                )
                "tools/list" -> handleToolsList(id)
                "tools/call" -> handleToolsCall(id, params)
                else -> rpcError(id, -32601, "Method not found: $method")
            }
        } catch (e: Exception) {
            AppLogger.e(TAG, "MCP RPC failed: method=$method", e)
            rpcError(id, -32603, "Internal error: ${e.message ?: "unknown"}")
        }
    }

    private fun handleToolsList(id: JsonElement): String {
        val tools = toolWhitelist.map { name -> describeTool(name) }
        return json.encodeToString(
            buildObject(
                "jsonrpc" to JsonPrimitive("2.0"),
                "id" to id,
                "result" to buildObject(
                    "tools" to JsonArray(tools.map { json.parseToJsonElement(json.encodeToString(it)) })
                )
            )
        )
    }

    private fun handleToolsCall(id: JsonElement, params: JsonObject): String {
        val name = params["name"]?.jsonPrimitive?.contentOrNull
            ?: return rpcError(id, -32602, "Invalid params: missing tool name")
        if (name !in toolWhitelist) {
            return rpcError(id, -32602, "Tool not allowed: $name")
        }

        val rawArgs = params["arguments"] as? JsonObject ?: JsonObject(emptyMap())
        val toolParams = rawArgs.entries
            .filter { it.value is JsonPrimitive }
            .map { ToolParameter(it.key, (it.value as JsonPrimitive).content) }

        val result = toolHandler.executeTool(AITool(name = name, parameters = toolParams))
        val text = when {
            result.success -> result.result?.toString() ?: "ok"
            else -> result.error ?: "tool execution failed"
        }

        return json.encodeToString(
            buildObject(
                "jsonrpc" to JsonPrimitive("2.0"),
                "id" to id,
                "result" to buildObject(
                    "content" to JsonArray(
                        listOf(
                            buildObject(
                                "type" to JsonPrimitive("text"),
                                "text" to JsonPrimitive(text)
                            )
                        )
                    ),
                    "isError" to JsonPrimitive(!result.success)
                )
            )
        )
    }

    private fun describeTool(name: String): ToolDescription {
        val schema = TOOL_SCHEMAS[name] ?: DEFAULT_OBJECT_SCHEMA
        return ToolDescription(
            name = name,
            title = name,
            description = TOOL_DESCRIPTIONS[name] ?: "Operit device tool: $name",
            inputSchema = schema
        )
    }

    private fun buildObject(vararg pairs: Pair<String, JsonElement>): JsonObject =
        JsonObject(linkedMapOf(*pairs))

    private fun rpcError(id: JsonElement, code: Int, message: String): String {
        return json.encodeToString(
            buildObject(
                "jsonrpc" to JsonPrimitive("2.0"),
                "id" to id,
                "error" to buildObject(
                    "code" to JsonPrimitive(code),
                    "message" to JsonPrimitive(message)
                )
            )
        )
    }

    companion object {
        private const val TAG = "DeviceMcpGateway"

        val DEFAULT_TOOL_WHITELIST: Set<String> = setOf(
            "list_files",
            "read_file",
            "write_file",
            "file_exists"
        )

        private val DEFAULT_OBJECT_SCHEMA = buildStaticObject(
            "type" to JsonPrimitive("object"),
            "properties" to buildStaticObject()
        )

        private fun buildStaticObject(vararg pairs: Pair<String, JsonElement>): JsonObject =
            JsonObject(linkedMapOf(*pairs))

        private val TOOL_SCHEMAS: Map<String, JsonObject> = mapOf(
            "list_files" to buildStaticObject(
                "type" to JsonPrimitive("object"),
                "properties" to buildStaticObject(
                    "path" to buildStaticObject("type" to JsonPrimitive("string")),
                    "environment" to buildStaticObject("type" to JsonPrimitive("string"))
                ),
                "required" to JsonArray(listOf(JsonPrimitive("path")))
            ),
            "read_file" to buildStaticObject(
                "type" to JsonPrimitive("object"),
                "properties" to buildStaticObject(
                    "path" to buildStaticObject("type" to JsonPrimitive("string")),
                    "environment" to buildStaticObject("type" to JsonPrimitive("string"))
                ),
                "required" to JsonArray(listOf(JsonPrimitive("path")))
            ),
            "write_file" to buildStaticObject(
                "type" to JsonPrimitive("object"),
                "properties" to buildStaticObject(
                    "path" to buildStaticObject("type" to JsonPrimitive("string")),
                    "content" to buildStaticObject("type" to JsonPrimitive("string")),
                    "environment" to buildStaticObject("type" to JsonPrimitive("string"))
                ),
                "required" to JsonArray(listOf(JsonPrimitive("path"), JsonPrimitive("content")))
            ),
            "file_exists" to buildStaticObject(
                "type" to JsonPrimitive("object"),
                "properties" to buildStaticObject(
                    "path" to buildStaticObject("type" to JsonPrimitive("string")),
                    "environment" to buildStaticObject("type" to JsonPrimitive("string"))
                ),
                "required" to JsonArray(listOf(JsonPrimitive("path")))
            )
        )

        private val TOOL_DESCRIPTIONS: Map<String, String> = mapOf(
            "list_files" to "List entries of a directory on the device workspace",
            "read_file" to "Read a text file from the device workspace",
            "write_file" to "Write a text file into the device workspace",
            "file_exists" to "Check whether a file or directory exists on the device"
        )
    }
}
