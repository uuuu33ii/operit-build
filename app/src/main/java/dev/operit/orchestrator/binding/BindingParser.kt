// BindingParser.kt —— DSL v0 Node JSON → NodeBinding 提取（字段名与冻结契约逐字一致）
package dev.operit.orchestrator.binding

import kotlinx.serialization.json.*

object BindingParser {
    fun fromNodeJson(node: JsonObject): NodeBinding {
        val binding = node["binding"]?.jsonObject
            ?: throw IllegalArgumentException("node ${node["id"]} missing binding")
        val output = node["output"]?.jsonObject
        val input = node["input"]?.jsonObject
        return NodeBinding(
            protocol = binding["protocol"]?.jsonPrimitive?.content
                ?: throw IllegalArgumentException("binding.protocol required (a2a|mcp|builtin)"),
            endpoint = binding["endpoint"]?.jsonPrimitive?.contentOrNull,
            authRef = binding["authRef"]?.jsonPrimitive?.contentOrNull,
            params = node["params"]?.jsonObject ?: JsonObject(emptyMap()),
            outputBindTo = output?.get("bindTo")?.jsonPrimitive?.contentOrNull,
            outputMode = output?.get("mode")?.jsonPrimitive?.contentOrNull ?: "final",
            inputRef = input?.get("\$ref")?.jsonPrimitive?.contentOrNull,
            maxIterations = node["maxIterations"]?.jsonPrimitive?.intOrNull ?: 8,   // v0 默认 8
            timeoutMs = node["timeoutMs"]?.jsonPrimitive?.longOrNull ?: 30_000L,
            retryMaxAttempts = node["retry"]?.jsonObject?.get("maxAttempts")?.jsonPrimitive?.intOrNull ?: 3,
            retryBaseMs = node["retry"]?.jsonObject?.get("baseMs")?.jsonPrimitive?.longOrNull ?: 1_000L,
        )
    }
}
