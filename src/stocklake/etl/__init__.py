"""Spark ETL raw -> clean (chủ: Hùng Dương).

Compaction không có module riêng: job raw -> clean đọc raw (nhiều file nhỏ do streaming và
collector ghi) và ghi lại thành ít file lớn ở clean (Planning mục 5(a), quyết định V8).
"""
