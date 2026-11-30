"""Chuyển schema trung lập sang Spark / pyarrow / Markdown. Import thư viện ngoài trong hàm."""

from __future__ import annotations

from collections.abc import Iterable

from stocklake.contracts.paths import RESTORED_DIR, STREAMING_SINK_TABLES, table_path
from stocklake.contracts.schemas import ALL_SCHEMAS, TableSchema
from stocklake.contracts.topics import ALL_TOPICS


def to_spark(schema: TableSchema):
    """Trả về pyspark.sql.types.StructType."""
    from pyspark.sql import types as T

    simple = {
        "string": T.StringType(),
        "int": T.IntegerType(),
        "long": T.LongType(),
        "double": T.DoubleType(),
        "boolean": T.BooleanType(),
        "date": T.DateType(),
        "timestamp": T.TimestampType(),
        "array<string>": T.ArrayType(T.StringType()),
    }
    return T.StructType([T.StructField(c.name, simple[c.type], c.nullable) for c in schema.columns])


def to_arrow(schema: TableSchema):
    """Trả về pyarrow.Schema (timestamp UTC, đơn vị micro giống Spark)."""
    import pyarrow as pa

    simple = {
        "string": pa.string(),
        "int": pa.int32(),
        "long": pa.int64(),
        "double": pa.float64(),
        "boolean": pa.bool_(),
        "date": pa.date32(),
        "timestamp": pa.timestamp("us", tz="UTC"),
        "array<string>": pa.list_(pa.string()),
    }
    return pa.schema([pa.field(c.name, simple[c.type], c.nullable) for c in schema.columns])


def to_markdown(schemas: Iterable[TableSchema] = ALL_SCHEMAS) -> str:
    """Sinh nội dung docs/data_dictionary.md."""
    lines = [
        "# Từ điển dữ liệu",
        "",
        "Sinh tự động từ `src/stocklake/contracts/schemas.py` bằng `make docs`. Không sửa tay.",
        "",
    ]
    for s in schemas:
        lines += [f"## {s.layer}.{s.name}", ""]
        if s.description:
            lines += [s.description, ""]
        lines.append(f"- Khoá chính: {', '.join(f'`{k}`' for k in s.primary_key)}")
        if s.layer == "topic":
            topic = next(t for t in ALL_TOPICS if t.schema is s)
            lines.append(f"- Kafka: topic `{topic.name}`, {topic.partitions} partition")
            lines.append(f"- Khoá bản tin (key): `{topic.key_field}`")
        else:
            lines.append(f"- Đường dẫn HDFS: `{table_path(s.layer, s.name)}`")
            if s.layer == "raw" and s.name in STREAMING_SINK_TABLES:
                root = table_path(s.layer, s.name)
                lines.append(
                    "- Ghi bằng sink file của Spark Structured Streaming (`_spark_metadata`). "
                    f"Dữ liệu khôi phục từ bản sao lưu nằm ở `{root}/{RESTORED_DIR}/<restore_id>`, "
                    "đọc gộp với gốc bảng (quyết định 21)"
                )
        if s.partition_by:
            parts = ", ".join(
                f"`{p}`" + (" (suy ra)" if p in s.derived_partitions else "")
                for p in s.partition_by
            )
            lines.append(f"- Phân vùng: {parts}")
        elif s.layer != "topic":
            lines.append("- Phân vùng: không")
        lines += [
            "",
            "| Cột | Kiểu | Null | Mô tả |",
            "|---|---|---|---|",
        ]
        for c in s.columns:
            null = "có" if c.nullable else "không"
            lines.append(f"| `{c.name}` | {c.type} | {null} | {c.description} |")
        lines.append("")
    return "\n".join(lines)


if __name__ == "__main__":
    print(to_markdown())
