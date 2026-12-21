// Budget.kt —— 节点级 maxIterations 与图级 maxLoopPerNode 交集控制（DSL v0 §3 ★字段）
package dev.operit.orchestrator.binding

/** 迭代预算：agentic 工具循环硬上限 = min(节点 maxIterations, 图 maxLoopPerNode)，至少为 1 */
class IterationBudget(private val graphMaxLoopPerNode: Int) {
    fun effectiveMaxIterations(nodeMaxIterations: Int): Int =
        minOf(nodeMaxIterations, graphMaxLoopPerNode).coerceAtLeast(1)
}
