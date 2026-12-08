"""区间纯函数测试。"""
from app.intervals import merge_intervals, missing_for_track, subtract_intervals


def test_merge_overlapping_and_adjacent():
    assert merge_intervals([(5, 10), (1, 3), (3, 5), (12, 15)]) == [
        (1, 10),
        (12, 15),
    ]


def test_merge_contained_does_not_shrink():
    assert merge_intervals([(1, 10), (2, 3), (4, 8)]) == [(1, 10)]


def test_subtract_basic_gaps():
    covered = merge_intervals([(2, 4), (7, 9)])
    assert subtract_intervals((0, 10), covered) == [(0, 2), (4, 7), (9, 10)]


def test_subtract_partial_overlap_at_edges():
    covered = merge_intervals([(0, 2), (8, 12)])
    assert subtract_intervals((1, 10), covered) == [(2, 8)]


def test_subtract_fully_covered():
    covered = merge_intervals([(0, 5), (5, 10)])
    assert subtract_intervals((1, 9), covered) == []


def test_missing_for_track_multiple_plans():
    planned = [(0, 10), (20, 30)]
    covered = [(4, 6), (9, 22)]
    # plan1 缺口 [0,4) [6,9)；plan2 缺口 [22,30)
    assert missing_for_track(planned, covered) == [(0, 4), (6, 9), (22, 30)]


def test_missing_when_nothing_covered():
    assert missing_for_track([(0, 5), (10, 15)], []) == [(0, 5), (10, 15)]


def test_decimal_seconds_supported():
    assert merge_intervals([(0.1, 0.5), (0.5, 0.9)]) == [(0.1, 0.9)]
    assert missing_for_track([(0.0, 1.0)], [(0.25, 0.75)]) == [
        (0.0, 0.25),
        (0.75, 1.0),
    ]
