// AuthRefResolver.kt —— authRef 密钥库对接（DSL v0 §3 binding.authRef）
// 契约：binding.authRef 形如 "vault://<key>"，不存明文，运行时经密钥库解析。
// 密钥库对接：Pangea Vault（环境变量 PANGEA_TOKEN / PANGEA_ENDPOINT 注入，见 shared/pangea.env）。
// 设计约束：
//  1) 解析结果仅在内存缓存（带 TTL），任何日志/异常/序列化路径均不得输出明文凭据；
//  2) 解析失败抛 SecretResolutionException（non-retryable），避免重试风暴打密钥库；
//  3) 支持离线 fallback：环境变量直接注入（OPERIT_SECRET_<KEY>），用于沙箱/测试。
package dev.operit.orchestrator.binding

import kotlinx.serialization.json.*
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.net.URI
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit

class SecretResolutionException(ref: String, cause: Throwable? = null) :
    IllegalStateException("authRef resolution failed: $ref", cause)

class AuthRefResolver(
    private val token: String? = System.getenv("PANGEA_TOKEN"),
    private val endpoint: String = System.getenv("PANGEA_ENDPOINT") ?: "https://api.pangea.ai",
    private val cacheTtlMs: Long = 5 * 60_000L,          // 内存缓存 TTL，防止密钥轮换后长时间使用旧值
) {
    private class Cached(val secret: String, val expiresAt: Long)

    private val cache = ConcurrentHashMap<String, Cached>()
    private val http: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(5, TimeUnit.SECONDS).build()

    /** 解析 "vault://xxx" → 明文凭据（仅返回给适配器，禁止落日志） */
    fun resolve(authRef: String?): String? {
        if (authRef.isNullOrBlank()) return null
        val uri = runCatching { URI(authRef) }.getOrElse {
            throw SecretResolutionException(authRef, it)
        }
        require(uri.scheme == "vault") { "unsupported authRef scheme: $authRef" }
        val key = uri.host ?: uri.schemeSpecificPart.trimStart('/')

        // 离线/测试通道：环境变量直注
        System.getenv("OPERIT_SECRET_" + key.replace('.', '_').replace('-', '_').uppercase())
            ?.let { return it }

        cache[key]?.takeIf { it.expiresAt > System.currentTimeMillis() }
            ?.let { return it.secret }

        val secret = fetchFromVault(key, authRef)
        cache[key] = Cached(secret, System.currentTimeMillis() + cacheTtlMs)
        return secret
    }

    /** 密钥轮换 / 热改后可手动失效缓存 */
    fun invalidate(authRef: String? = null) {
        if (authRef == null) cache.clear()
        else URI(authRef).let { cache.remove(it.host ?: it.schemeSpecificPart.trimStart('/')) }
    }

    private fun fetchFromVault(key: String, authRef: String): String {
        val t = token ?: throw SecretResolutionException(authRef, IllegalStateException("PANGEA_TOKEN missing"))
        val body = buildJsonObject { put("filter", buildJsonObject { put("name", key) }) }.toString()
        val req = Request.Builder()
            .url("$endpoint/v1/vault/get")
            .header("Authorization", "Bearer $t")
            .post(body.toRequestBody("application/json".toMediaType()))
            .build()
        val resp = runCatching { http.newCall(req).execute() }
            .getOrElse { throw SecretResolutionException(authRef, it) }
        resp.use { r ->
            if (r.code != 200) throw SecretResolutionException(authRef, IllegalStateException("vault http ${r.code}"))
            return runCatching {
                Json.parseToJsonElement(r.body!!.string()).jsonObject["result"]!!
                    .jsonObject["data"]!!.jsonObject.toMap().values
                    .firstNotNullOf { v -> v.jsonObject["secret"]?.jsonPrimitive?.content }
            }.getOrElse { throw SecretResolutionException(authRef, it) }
        }
    }
}
