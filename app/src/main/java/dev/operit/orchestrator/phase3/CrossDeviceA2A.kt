// CrossDeviceA2A.kt —— 三期③跨设备 A2A：设备发现、任务迁移协议、状态同步
// 设备逻辑单点隔离原则：引擎层（Saga/OrchestratorV2）只认识 DeviceTransport 接口；
// 一切与设备相关的 IO（HTTP/SSE/JSON-RPC、endpoint、鉴权）全部收敛在适配层的
// A2aDeviceTransport —— 它内部 100% 复用二期冻结的 A2aBindingAdapter（message/send over JSON-RPC），
// 不新建第二套设备通信路径。
package dev.operit.orchestrator.phase3

import dev.operit.orchestrator.CheckpointManager
import dev.operit.orchestrator.GraphState
import dev.operit.orchestrator.binding.A2aBindingAdapter
import dev.operit.orchestrator.binding.AuthRefResolver
import dev.operit.orchestrator.binding.NodeBinding
import kotlinx.serialization.json.*

// ---------- 设备目录：注册 / 心跳 / 发现（按能力过滤，负载升序） ----------
data class DeviceInfo(
    val deviceId: String,
    val endpoint: String,             // A2A agentUrl（binding.endpoint 同源）
    val capabilities: Set<String>,    // 如 setOf("frida", "root", "arm64")
    val load: Int = 0,
    val lastSeenMs: Long = System.currentTimeMillis(),
)

class DeviceDirectory {
    private val devices = java.util.concurrent.ConcurrentHashMap<String, DeviceInfo>()

    fun register(info: DeviceInfo) { devices[info.deviceId] = info }
    fun heartbeat(deviceId: String, load: Int): DeviceInfo? =
        devices[deviceId]?.let {
            val updated = it.copy(load = load, lastSeenMs = System.currentTimeMillis())
            devices[deviceId] = updated; updated
        }
    /** 发现：能力全量覆盖 + 心跳新鲜度过滤，负载升序返回 */
    fun discover(requiredCapabilities: Set<String>, staleAfterMs: Long = 120_000L): List<DeviceInfo> =
        devices.values
            .filter { it.capabilities.containsAll(requiredCapabilities) }
            .filter { System.currentTimeMillis() - it.lastSeenMs <= staleAfterMs }
            .sortedBy { it.load }

    fun get(deviceId: String): DeviceInfo? = devices[deviceId]
}

// ---------- 适配层唯一设备出口（引擎只依赖此接口；单点隔离在适配层） ----------
interface DeviceTransport {
    suspend fun send(deviceId: String, payload: JsonObject): JsonObject
    suspend fun pull(deviceId: String, sagaId: String): JsonObject?
}

/** 生产实现：设备通信完全复用二期 A2aBindingAdapter（message/send），skillId 固定走编排器技能 */
class A2aDeviceTransport(
    private val a2a: A2aBindingAdapter,
    private val directory: DeviceDirectory,
    private val authRef: String? = null,          // vault:// 引用，经 AuthRefResolver 解析，不落明文
) : DeviceTransport {
    override suspend fun send(deviceId: String, payload: JsonObject): JsonObject {
        val device = directory.get(deviceId) ?: error("unknown device: $deviceId")
        val binding = NodeBinding(
            protocol = "a2a", endpoint = device.endpoint, authRef = authRef,
            params = buildJsonObject {
                put("skillId", "orchestrator.device-op")
                put("args", payload)
            },
            outputBindTo = null, outputMode = "final", inputRef = null,
        )
        var resp: JsonElement = JsonNull
        a2a.execute(binding, JsonObject(emptyMap())) { resp = it }
        return resp as? JsonObject ?: buildJsonObject { put("raw", resp) }
    }
    override suspend fun pull(deviceId: String, sagaId: String): JsonObject? =
        send(deviceId, buildJsonObject {
            put("op", "state-pull"); put("sagaId", sagaId)
        })["state"]?.jsonObject
}

// ---------- 任务迁移协议：序列化快照（复用一期 CheckpointManager 产物）→ 推送目标设备 → 远端续跑 ----------
class TaskMigrationProtocol(
    private val transport: DeviceTransport,
    private val cp: CheckpointManager,
    private val tracer: dev.operit.orchestrator.phase4.TraceSink? = null,   // 【四期】可选埋点
) {
    /** 迁移：把本地最新 checkpoint (nextNode, state) 打包推送；成功后在本地登记迁移标记 */
    suspend fun migrate(sagaId: String, version: Int, targetDeviceId: String): JsonObject {
        val snap = cp.load(sagaId)
            ?: error("no checkpoint to migrate for $sagaId（迁移前提：任务已至少落过一次盘）")
        val (nextNode, state) = snap
        dev.operit.orchestrator.phase4.TraceContext.newTrace(sagaId, tracer).emit("migrate",
            nodeId = nextNode, attrs = buildJsonObject { put("target", targetDeviceId); put("sagaId", sagaId) })
        val resp = transport.send(targetDeviceId, buildJsonObject {
            put("op", "task-migrate")
            put("sagaId", sagaId)
            put("version", version)
            put("nextNode", nextNode)                       // 断点续跑指针（一期 fix#3 语义）
            put("state", state.raw)
            put("fingerprint", state.fingerprint())         // SHA-256 指纹，远端校验
        })
        require(resp["ok"]?.jsonPrimitive?.booleanOrNull == true) {
            "device $targetDeviceId rejected migration: ${resp["reason"]?.jsonPrimitive?.contentOrNull}"
        }
        dev.operit.orchestrator.phase4.TraceContext.newTrace(sagaId, tracer).emit("migrate_ack",
            nodeId = nextNode, attrs = buildJsonObject {
                put("target", targetDeviceId); put("sagaId", sagaId)
                resp["resumedFrom"]?.let { put("resumedFrom", it) }
            })
        cp.save(sagaId, version, "__migrated__:$targetDeviceId", state)   // 本地登记：已迁出，勿重复续跑
        return resp
    }
}

// ---------- 状态同步：双向 push/pull（差异经 fingerprint 判重，避免无效传输） ----------
class StateSync(private val transport: DeviceTransport,
                private val tracer: dev.operit.orchestrator.phase4.TraceSink? = null) {   // 【四期】可选埋点
    private val lastPushed = java.util.concurrent.ConcurrentHashMap<String, String>()

    suspend fun push(deviceId: String, sagaId: String, state: GraphState): Boolean {
        val fp = state.fingerprint()
        if (lastPushed[sagaId] == fp) return false          // 指纹未变 → 跳过
        transport.send(deviceId, buildJsonObject {
            put("op", "state-push"); put("sagaId", sagaId)
            put("state", state.raw); put("fingerprint", fp)
        })
        lastPushed[sagaId] = fp
        dev.operit.orchestrator.phase4.TraceContext.newTrace(sagaId, tracer).emit("sync",
            attrs = buildJsonObject { put("op", "push"); put("device", deviceId); put("transferred", true) })
        return true
    }
    suspend fun pull(deviceId: String, sagaId: String): GraphState? =
        transport.pull(deviceId, sagaId)?.let {
            dev.operit.orchestrator.phase4.TraceContext.newTrace(sagaId, tracer).emit("sync",
                attrs = buildJsonObject { put("op", "pull"); put("device", deviceId); put("transferred", true) })
            GraphState(it)
        }
}
