package com.ai.assistance.operit.integrations.http

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/**
 * 简单的滑动窗口限流器（按客户端标识 / IP 维度）。
 * 线程安全，适用于 NanoHTTPD 工作线程并发调用。
 *
 * @param maxRequests 窗口内允许的最大请求数
 * @param windowMillis 窗口长度（毫秒）
 */
class RequestRateLimiter(
    private val maxRequests: Int,
    private val windowMillis: Long
) {

    private data class Window(
        val startMillis: AtomicLong = AtomicLong(0L),
        val count: AtomicLong = AtomicLong(0L)
    )

    private val buckets = ConcurrentHashMap<String, Window>()

    /**
     * 尝试为指定 key 获取一个请求配额。
     * @return true 表示允许通过；false 表示已超限，应返回 429。
     */
    fun tryAcquire(key: String): Boolean {
        if (maxRequests <= 0 || windowMillis <= 0) {
            return true // 未启用限流
        }
        val now = System.currentTimeMillis()
        val window = buckets.computeIfAbsent(key) { Window() }
        while (true) {
            val start = window.startMillis.get()
            if (now - start >= windowMillis) {
                // 过期窗口：重置起点并清零计数（CAS 失败则重读）
                if (window.startMillis.compareAndSet(start, now)) {
                    window.count.set(0L)
                    continue
                }
                continue
            }
            val current = window.count.get()
            if (current >= maxRequests) {
                return false
            }
            if (window.count.compareAndSet(current, current + 1)) {
                return true
            }
        }
    }

    fun reset() {
        buckets.clear()
    }
}
