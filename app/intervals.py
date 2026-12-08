"""区间合并与缺段计算的纯函数，无 IO、无锁，便于单测。

区间统一使用 [start, end) 半开半闭约定，单位秒（允许小数）。
"""
from __future__ import annotations

from typing import List, Sequence, Tuple

Interval = Tuple[float, float]


def merge_intervals(intervals: Sequence[Interval]) -> List[Interval]:
    """把若干区间合并为互不相交、按起点升序排列的区间列表。"""
    if not intervals:
        return []
    ordered = sorted(intervals, key=lambda iv: iv[0])
    merged: List[Interval] = []
    cur_start, cur_end = ordered[0]
    for start, end in ordered[1:]:
        if start <= cur_end:
            # 相邻（start == cur_end）也合并，结果仍是 [start, end)
            if end > cur_end:
                cur_end = end
        else:
            merged.append((cur_start, cur_end))
            cur_start, cur_end = start, end
    merged.append((cur_start, cur_end))
    return merged


def subtract_intervals(planned: Interval, covered: Sequence[Interval]) -> List[Interval]:
    """求单个计划区间 planned 减去已覆盖区间集合 covered 后的缺口。

    covered 需为 merge_intervals 的输出（已合并、升序）。
    返回的缺口同样已合并、升序。
    """
    plan_start, plan_end = planned
    if plan_end <= plan_start:
        return []
    gaps: List[Interval] = []
    cursor = plan_start
    for cov_start, cov_end in covered:
        if cov_end <= cursor:
            continue  # 覆盖段完全在游标之前
        if cov_start >= plan_end:
            break  # 覆盖段已经超出计划范围
        if cov_start > cursor:
            gaps.append((cursor, min(cov_start, plan_end)))
        cursor = max(cursor, cov_end)
        if cursor >= plan_end:
            break
    if cursor < plan_end:
        gaps.append((cursor, plan_end))
    return gaps


def missing_for_track(planned: Sequence[Interval],
                      covered: Sequence[Interval]) -> List[Interval]:
    """对一条轨的所有计划区间统一减去已覆盖集合，返回缺段列表。"""
    merged_covered = merge_intervals(covered)
    gaps: List[Interval] = []
    for plan in planned:
        gaps.extend(subtract_intervals(plan, merged_covered))
    return merge_intervals(gaps)
