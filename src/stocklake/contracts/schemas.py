"""Schema trung lập (Python thuần) cho mọi topic và bảng. Không import thư viện ngoài."""

from __future__ import annotations

from dataclasses import dataclass

TYPES = ("string", "int", "long", "double", "boolean", "date", "timestamp", "array<string>")
LAYERS = ("topic", "raw", "clean", "curated")


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    nullable: bool = True
    description: str = ""

    def __post_init__(self) -> None:
        if self.type not in TYPES:
            raise ValueError(f"Kiểu không hợp lệ: {self.type!r} (cột {self.name})")


@dataclass(frozen=True)
class TableSchema:
    name: str
    layer: str
    columns: tuple[Column, ...]
    primary_key: tuple[str, ...]
    partition_by: tuple[str, ...] = ()
    description: str = ""
    # Cột phân vùng suy ra khi ghi (vd year, month), không có trong columns.
    derived_partitions: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.layer not in LAYERS:
            raise ValueError(f"Layer không hợp lệ: {self.layer!r}")
        names = [c.name for c in self.columns]
        if len(set(names)) != len(names):
            raise ValueError(f"{self.layer}.{self.name}: tên cột trùng")
        for k in self.primary_key:
            if k not in names:
                raise ValueError(f"{self.layer}.{self.name}: khoá {k!r} không phải cột")
        for d in self.derived_partitions:
            if d in names:
                raise ValueError(f"{self.layer}.{self.name}: {d!r} đã là cột thật")
        for p in self.partition_by:
            if p not in names and p not in self.derived_partitions:
                raise ValueError(f"{self.layer}.{self.name}: phân vùng {p!r} không tồn tại")

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns)


def _c(name: str, type_: str, nullable: bool = False, description: str = "") -> Column:
    # Mặc định not null cho gọn; truyền nullable=True khi cho phép null.
    return Column(name, type_, nullable, description)


_META_RAW = (
    _c("source", "string", description="Nguồn dữ liệu"),
    _c("ingest_ts", "timestamp", description="Lúc ghi vào hệ thống (UTC)"),
    _c("available_at", "timestamp", description="Lúc dữ liệu được coi là đã biết (UTC)"),
)


def _ohlc(unit: str) -> tuple[Column, ...]:
    """Bốn cột giá OHLC; `unit` ghi vào mô tả (đơn vị và loại giá của bảng)."""
    names = (
        ("open", "Giá mở cửa"),
        ("high", "Giá cao nhất"),
        ("low", "Giá thấp nhất"),
        ("close", "Giá đóng cửa"),
    )
    return tuple(_c(n, "double", description=f"{d} ({unit})") for n, d in names)


# ---------------------------------------------------------------- topics

INTRADAY_PRICES_TOPIC = TableSchema(
    name="intraday_prices",
    layer="topic",
    columns=(
        _c("symbol", "string", description="Mã chứng khoán"),
        _c("bar_ts", "long", description="Epoch ms, thời điểm mở nến"),
        *_ohlc("đồng"),
        _c("volume", "long", description="Khối lượng khớp trong phút (cổ phiếu)"),
        _c("source", "string", description="vci, vndirect, kbs, replay"),
        _c("produced_ts", "long", description="Epoch ms, lúc producer gửi"),
        _c("available_at", "long", description="Epoch ms"),
        _c("replay_run_id", "string", nullable=True, description="Chỉ có khi phát lại"),
    ),
    primary_key=("symbol", "bar_ts", "source"),
    description="Nến 1 phút realtime; key = symbol, 6 partition",
)

MARKET_NEWS_TOPIC = TableSchema(
    name="market_news",
    layer="topic",
    columns=(
        _c("news_id", "string", description="SHA-1 của link"),
        _c("feed", "string", description="cafef, vietstock, vnexpress"),
        _c("title", "string", description="Tiêu đề tin"),
        _c("link", "string", description="Đường dẫn bài viết gốc"),
        _c(
            "summary",
            "string",
            nullable=True,
            description="Tóm tắt (description của RSS, đã bỏ thẻ HTML, tối đa 1000 ký tự)",
        ),
        _c("published_ts", "long", description="Epoch ms"),
        _c("produced_ts", "long", description="Epoch ms"),
        _c("available_at", "long", description="Epoch ms"),
    ),
    primary_key=("news_id",),
    description="Tin tức RSS; key = news_id, 1 partition",
)

# ---------------------------------------------------------------- raw

_FLOW_COLS = (
    _c("buy_vol", "long", description="Khối lượng khối ngoại mua (cổ phiếu)"),
    _c("sell_vol", "long", description="Khối lượng khối ngoại bán (cổ phiếu)"),
    _c("net_vol", "long", description="Khối lượng khối ngoại ròng = mua - bán (cổ phiếu)"),
    _c("buy_val", "double", description="Giá trị khối ngoại mua (đồng)"),
    _c("sell_val", "double", description="Giá trị khối ngoại bán (đồng)"),
    _c("net_val", "double", description="Giá trị khối ngoại ròng = mua - bán (đồng)"),
    _c(
        "room_left",
        "double",
        nullable=True,
        description="Room còn lại của khối ngoại theo nguồn; null với chỉ số VNINDEX",
    ),
)

RAW_DAILY_OHLCV = TableSchema(
    name="daily_ohlcv",
    layer="raw",
    columns=(
        _c("symbol", "string", description="Mã chứng khoán (VNINDEX là chỉ số toàn thị trường)"),
        _c("trade_date", "date", description="Ngày giao dịch (giờ VN)"),
        *_ohlc("giá điều chỉnh, đơn vị theo price_unit; VNINDEX, VN30 tính bằng điểm"),
        _c("volume", "long", description="Khối lượng khớp trong ngày (cổ phiếu)"),
        _c("raw_close", "double", nullable=True, description="Null nếu nguồn không có"),
        _c("price_unit", "string", description="Đơn vị giá gốc của nguồn"),
        *_META_RAW,
    ),
    primary_key=("symbol", "trade_date", "source"),
    partition_by=("source", "year"),
    derived_partitions=("year",),
    description="Nến ngày theo đơn vị gốc của nguồn",
)

RAW_FOREIGN_FLOW = TableSchema(
    name="foreign_flow",
    layer="raw",
    columns=(
        _c("symbol", "string", description="Mã chứng khoán (VNINDEX là chỉ số toàn thị trường)"),
        _c("trade_date", "date", description="Ngày giao dịch (giờ VN)"),
        *_FLOW_COLS,
        *_META_RAW,
    ),
    primary_key=("symbol", "trade_date", "source"),
    partition_by=("source", "year"),
    derived_partitions=("year",),
    description="Giao dịch khối ngoại theo ngày",
)

_PROFILE_COLS = (
    _c("symbol", "string", description="Mã chứng khoán"),
    _c("snapshot_date", "date", description="Ngày chụp hồ sơ (giờ VN)"),
    _c(
        "exchange", "string", nullable=True, description="Sàn niêm yết (HOSE, HNX, UPCOM, DELISTED)"
    ),
    _c("company_name", "string", nullable=True, description="Tên công ty"),
    _c("icb_code", "string", nullable=True, description="Mã ngành ICB cấp 2"),
    _c("listed_date", "date", nullable=True, description="Ngày niêm yết"),
)

RAW_COMPANY_PROFILE = TableSchema(
    name="company_profile",
    layer="raw",
    columns=(*_PROFILE_COLS, *_META_RAW),
    primary_key=("symbol", "snapshot_date"),
    partition_by=("snapshot_date",),
    description="Ảnh chụp hồ sơ doanh nghiệp, không dùng làm feature lịch sử",
)

RAW_MACRO_DAILY = TableSchema(
    name="macro_daily",
    layer="raw",
    columns=(
        _c("series_id", "string", description="Mã chuỗi vĩ mô (vd ^GSPC, DGS10)"),
        _c(
            "obs_date", "date", description="Ngày quan sát theo lịch của thị trường phát hành chuỗi"
        ),
        _c(
            "value",
            "double",
            nullable=True,
            description="Giá trị quan sát, đơn vị theo từng chuỗi; null nếu nguồn không có số",
        ),
        *_META_RAW,
    ),
    primary_key=("series_id", "obs_date", "source"),
    partition_by=("source",),
    description="Chuỗi vĩ mô hằng ngày (yfinance, FRED)",
)

_KAFKA_COLS = (
    _c("kafka_partition", "int", description="Partition Kafka của bản tin"),
    _c("kafka_offset", "long", description="Offset của bản tin trong partition Kafka"),
    _c("kafka_ts", "timestamp", description="Thời điểm Kafka ghi bản tin (UTC)"),
    _c("spark_batch_ts", "timestamp", description="Thời điểm Spark xử lý micro-batch (UTC)"),
)

RAW_INTRADAY_HISTORY = TableSchema(
    name="intraday_history",
    layer="raw",
    columns=(
        _c("symbol", "string", description="Mã chứng khoán"),
        _c("bar_ts", "timestamp", description="Giờ mở nến (UTC)"),
        *_ohlc("đồng"),
        _c("volume", "long", description="Khối lượng khớp trong phút (cổ phiếu)"),
        *_META_RAW,
        _c("ingest_run_id", "string", description="Id lượt chạy collector đã ghi dòng này"),
    ),
    primary_key=("symbol", "bar_ts", "source"),
    partition_by=("source", "year"),
    derived_partitions=("year",),
    description="Lịch sử nến 1 phút tải batch bởi collector (không qua Kafka); year theo giờ VN",
)

RAW_INTRADAY_PRICES = TableSchema(
    name="intraday_prices",
    layer="raw",
    columns=(
        _c("symbol", "string", description="Mã chứng khoán"),
        _c("bar_ts", "timestamp", description="Giờ mở nến (UTC)"),
        *_ohlc("đồng"),
        _c("volume", "long", description="Khối lượng khớp trong phút (cổ phiếu)"),
        _c("produced_ts", "timestamp", description="Lúc producer gửi (UTC)"),
        _c(
            "replay_run_id",
            "string",
            nullable=True,
            description="Id lượt phát lại; null với dữ liệu thật",
        ),
        _c("trade_date", "date", description="Ngày theo giờ VN"),
        *_META_RAW,
        *_KAFKA_COLS,
    ),
    primary_key=("symbol", "bar_ts", "source"),
    partition_by=("trade_date",),
    description="Nến 1 phút từ Kafka; cột thời gian đã đổi sang timestamp",
)

RAW_MARKET_NEWS = TableSchema(
    name="market_news",
    layer="raw",
    columns=(
        _c("news_id", "string", description="SHA-1 của link"),
        _c("feed", "string", description="Nguồn RSS: cafef, vietstock, vnexpress"),
        _c("title", "string", description="Tiêu đề tin"),
        _c("link", "string", description="Đường dẫn bài viết gốc"),
        _c(
            "summary",
            "string",
            nullable=True,
            description="Tóm tắt (description của RSS, đã bỏ thẻ HTML, tối đa 1000 ký tự)",
        ),
        _c("published_ts", "timestamp", description="Thời điểm đăng tin (UTC)"),
        _c("produced_ts", "timestamp", description="Lúc producer gửi (UTC)"),
        _c("ingest_date", "date", description="Ngày VN (UTC+7) của kafka_ts; cột phân vùng"),
        *_META_RAW,
        *_KAFKA_COLS,
    ),
    primary_key=("news_id",),
    partition_by=("ingest_date",),
    description="Tin tức từ Kafka; source = feed",
)

# ---------------------------------------------------------------- clean

CLEAN_DAILY_OHLCV = TableSchema(
    name="daily_ohlcv",
    layer="clean",
    columns=(
        _c("symbol", "string", description="Mã chứng khoán (VNINDEX là chỉ số toàn thị trường)"),
        _c("trade_date", "date", description="Ngày giao dịch (giờ VN)"),
        *_ohlc("giá điều chỉnh; cổ phiếu tính bằng đồng, VNINDEX và VN30 bằng điểm"),
        _c(
            "raw_close",
            "double",
            nullable=True,
            description=(
                "Giá đóng cửa chưa điều chỉnh (cổ phiếu: đồng, chỉ số: điểm); "
                "null nếu nguồn không có"
            ),
        ),
        _c("volume", "long", description="Khối lượng khớp trong ngày (cổ phiếu)"),
        _c("source", "string", description="Nguồn được chọn"),
        _c(
            "available_at",
            "timestamp",
            description="Lúc dữ liệu được coi là đã biết (UTC; ngày D 15:30 giờ VN)",
        ),
        _c(
            "dq_flags",
            "array<string>",
            description="Cờ chất lượng của dòng (vd low_gt_open_close); mảng rỗng nếu không có",
        ),
    ),
    primary_key=("symbol", "trade_date"),
    partition_by=("year",),
    derived_partitions=("year",),
    description=(
        "Giá đã điều chỉnh (cổ phiếu tính bằng đồng, VNINDEX và VN30 bằng điểm); "
        "sắp xếp theo symbol"
    ),
)

CLEAN_FOREIGN_FLOW = TableSchema(
    name="foreign_flow",
    layer="clean",
    columns=(
        _c("symbol", "string", description="Mã chứng khoán (VNINDEX là chỉ số toàn thị trường)"),
        _c("trade_date", "date", description="Ngày giao dịch (giờ VN)"),
        *_FLOW_COLS,
        *_META_RAW,
    ),
    primary_key=("symbol", "trade_date"),
    partition_by=("year",),
    derived_partitions=("year",),
    description="Như raw, đã chuẩn hoá kiểu",
)

CLEAN_COMPANY_PROFILE = TableSchema(
    name="company_profile",
    layer="clean",
    columns=(*_PROFILE_COLS, *_META_RAW),
    primary_key=("symbol",),
    description="Bản mới nhất của từng mã",
)

CLEAN_MACRO_DAILY = TableSchema(
    name="macro_daily",
    layer="clean",
    columns=(
        _c("series_id", "string", description="Mã chuỗi vĩ mô (vd ^GSPC, DGS10)"),
        _c(
            "obs_date", "date", description="Ngày quan sát theo lịch của thị trường phát hành chuỗi"
        ),
        _c(
            "value",
            "double",
            nullable=True,
            description="Giá trị quan sát, đơn vị theo từng chuỗi; null nếu nguồn không có số",
        ),
        _c(
            "available_at",
            "timestamp",
            description="Lúc quan sát được coi là đã biết (UTC; yahoo D+1, FRED D+2, 08:00 VN)",
        ),
    ),
    primary_key=("series_id", "obs_date"),
    description="Chuỗi vĩ mô đã khử trùng",
)

CLEAN_INTRADAY_1M = TableSchema(
    name="intraday_1m",
    layer="clean",
    columns=(
        _c("symbol", "string", description="Mã chứng khoán"),
        _c("bar_ts", "timestamp", description="Giờ mở nến (UTC)"),
        *_ohlc("đồng"),
        _c("volume", "long", description="Khối lượng khớp trong phút (cổ phiếu)"),
        _c(
            "source",
            "string",
            description="Nguồn của dòng được chọn (history: nguồn của file, vd vci; "
            "streaming: tên nguồn thật; replay có run id: replay)",
        ),
        _c("trade_date", "date", description="Ngày giao dịch theo giờ VN, tính lại từ bar_ts"),
        _c(
            "available_at",
            "timestamp",
            description="Lúc nến được coi là đã biết (UTC; bar_ts + 1 phút)",
        ),
    ),
    primary_key=("symbol", "bar_ts"),
    partition_by=("year", "month"),
    derived_partitions=("year", "month"),
    description="Nến 1 phút đã khử trùng; sắp xếp theo symbol",
)

CLEAN_MARKET_NEWS = TableSchema(
    name="market_news",
    layer="clean",
    columns=(
        _c("news_id", "string", description="SHA-1 của link"),
        _c("feed", "string", description="Nguồn RSS: cafef, vietstock, vnexpress"),
        _c("title", "string", description="Tiêu đề tin"),
        _c("link", "string", description="Đường dẫn bài viết gốc"),
        _c(
            "summary",
            "string",
            nullable=True,
            description="Tóm tắt (description của RSS, đã bỏ thẻ HTML, tối đa 1000 ký tự)",
        ),
        _c("published_ts", "timestamp", description="Thời điểm đăng tin (UTC)"),
        _c("produced_ts", "timestamp", description="Lúc producer gửi (UTC)"),
        *_META_RAW,
    ),
    primary_key=("news_id",),
    partition_by=("year", "month"),
    derived_partitions=("year", "month"),
    description="Tin tức đã khử trùng",
)

CLEAN_TRADING_CALENDAR = TableSchema(
    name="trading_calendar",
    layer="clean",
    columns=(
        _c("trade_date", "date", description="Ngày lịch"),
        _c(
            "is_trading_day",
            "boolean",
            description="True nếu VNINDEX có nến ngày đó (không phải cuối tuần/ngày lễ)",
        ),
    ),
    primary_key=("trade_date",),
    description="Lịch giao dịch suy ra từ VNINDEX",
)

# ---------------------------------------------------------------- curated

CURATED_MARKET_DAILY = TableSchema(
    name="market_daily",
    layer="curated",
    columns=(
        _c("trade_date", "date", description="Ngày phiên giao dịch"),
        _c("advancers", "int", description="Số mã tăng"),
        _c("decliners", "int", description="Số mã giảm"),
        _c("unchanged", "int", description="Số mã đứng giá"),
        _c(
            "total_volume",
            "long",
            description="Tổng khối lượng của tập mã tính trong phiên (cổ phiếu)",
        ),
        _c(
            "total_value",
            "double",
            description="Xấp xỉ tổng giá trị = Σ close điều chỉnh × volume (đồng)",
        ),
        _c("foreign_net_val", "double", nullable=True, description="Khối ngoại ròng toàn sàn"),
        _c(
            "vnindex_close",
            "double",
            nullable=True,
            description="Điểm đóng cửa VNINDEX (điểm); null nếu thiếu nến",
        ),
    ),
    primary_key=("trade_date",),
    description="Tổng hợp thị trường theo ngày",
)

CURATED_SYMBOL_DAILY_FEATURES = TableSchema(
    name="symbol_daily_features",
    layer="curated",
    columns=(
        _c("symbol", "string", description="Mã chứng khoán"),
        _c("trade_date", "date", description="Ngày phiên t của mẫu (dự đoán lúc 15:30 giờ VN)"),
        _c(
            "ret_1d",
            "double",
            nullable=True,
            description="Lợi suất 1 phiên = close_t / close_{t-1} - 1 (tỉ lệ)",
        ),
        _c(
            "ret_5d",
            "double",
            nullable=True,
            description="Lợi suất 5 phiên = close_t / close_{t-5} - 1 (tỉ lệ)",
        ),
        _c(
            "ret_20d",
            "double",
            nullable=True,
            description="Lợi suất 20 phiên = close_t / close_{t-20} - 1 (tỉ lệ)",
        ),
        _c("vol_20d", "double", nullable=True, description="Độ biến động 20 ngày"),
        _c("volume_ratio_20d", "double", nullable=True, description="KL / TB 20 ngày"),
        _c("foreign_net_5d", "double", nullable=True, description="Khối ngoại ròng 5 ngày"),
        _c("macro_vol_20d", "double", nullable=True, description="Biến động vĩ mô"),
        _c(
            "sp500_ret_1d",
            "double",
            nullable=True,
            description="Lợi suất 1 phiên S&P 500 (as-of available_at)",
        ),
        _c("feature_available_at", "timestamp", description="Max available_at của đầu vào"),
        _c("label_up_t5", "int", nullable=True, description="1 nếu giá sau 5 phiên tăng"),
    ),
    primary_key=("symbol", "trade_date"),
    description="Bảng feature cho mô hình",
)

CURATED_DQ_REPORT = TableSchema(
    name="dq_report",
    layer="curated",
    columns=(
        _c("run_id", "string", description="Id lượt chạy kiểm tra"),
        _c("table_name", "string", description="Bảng được kiểm tra"),
        _c("check_name", "string", description="Tên phép kiểm tra"),
        _c(
            "metric_value", "double", nullable=True, description="Giá trị đo được của phép kiểm tra"
        ),
        _c("threshold", "double", nullable=True, description="Ngưỡng so sánh với metric_value"),
        _c("passed", "boolean", description="Phép kiểm tra đạt hay không"),
        _c("run_ts", "timestamp", description="Lúc chạy kiểm tra (UTC)"),
    ),
    primary_key=("run_id", "table_name", "check_name"),
    description="Kết quả kiểm tra chất lượng dữ liệu",
)

CURATED_ML_RESULTS = TableSchema(
    name="ml_results",
    layer="curated",
    columns=(
        _c("run_id", "string", description="Id lượt chạy huấn luyện"),
        _c("scenario", "string", description="Kịch bản: clean hoặc một kịch bản leak_*"),
        _c(
            "model",
            "string",
            description="Mô hình và tập đánh giá, dạng <model>@<split>, vd logreg@test",
        ),
        _c("accuracy", "double", nullable=True, description="Độ chính xác trên tập đánh giá (0-1)"),
        _c(
            "f1_macro",
            "double",
            nullable=True,
            description="F1-macro: trung bình F1 của hai lớp (0-1)",
        ),
        _c("auc", "double", nullable=True, description="Diện tích dưới đường ROC (0-1)"),
        _c("train_start", "date", description="Ngày đầu của tập train"),
        _c("train_end", "date", description="Ngày cuối của tập train"),
        _c(
            "test_start",
            "date",
            description="Ngày đầu của tập được đánh giá (validation hoặc test)",
        ),
        _c(
            "test_end", "date", description="Ngày cuối của tập được đánh giá (validation hoặc test)"
        ),
    ),
    primary_key=("run_id", "scenario", "model"),
    description="Kết quả mô hình baseline và leakage test",
)

CURATED_ML_LEAKAGE_GUARD = TableSchema(
    name="ml_leakage_guard",
    layer="curated",
    columns=(
        _c("run_id", "string", description="Khớp run_id của ml_results"),
        _c("scenario", "string", description="clean hoặc một kịch bản leak_*"),
        _c("rule", "string", description="Luật thời điểm bộ kiểm áp cho kịch bản"),
        _c("rows_checked", "long", description="Số dòng có nhãn được kiểm"),
        _c(
            "violations",
            "long",
            description="Số dòng vi phạm luật (feature có sau thời điểm dự đoán t 15:30 VN)",
        ),
        _c(
            "rows_using_unavailable",
            "long",
            nullable=True,
            description="Số dòng dùng quan sát vĩ mô/S&P 500 chưa có lúc dự đoán (chỉ rò rỉ 2)",
        ),
        _c(
            "rows_using_unavailable_macro_vol",
            "long",
            nullable=True,
            description="Như trên, riêng macro_vol_20d",
        ),
        _c(
            "rows_using_unavailable_sp500",
            "long",
            nullable=True,
            description="Như trên, riêng sp500_ret_1d",
        ),
        _c("expected_violations", "boolean", description="Kịch bản cố ý rò rỉ theo thời điểm"),
        _c("run_ts", "timestamp", description="Lúc chạy (UTC)"),
    ),
    primary_key=("run_id", "scenario"),
    description="Số dòng bộ kiểm chặn rò rỉ bắt được theo từng kịch bản của một lần chạy ML",
)

CURATED_BENCHMARK_RESULTS = TableSchema(
    name="benchmark_results",
    layer="curated",
    columns=(
        _c(
            "suite",
            "string",
            description="Bộ benchmark: storage, scaleout, streaming, fault_tolerance",
        ),
        _c("run_id", "string", description="Id lượt chạy benchmark"),
        _c("case", "string", description="Tình huống đo (cấu hình/kịch bản con của bộ)"),
        _c("metric", "string", description="Tên chỉ số đo (vd read_seconds, bytes)"),
        _c("value", "double", description="Giá trị đo, đơn vị ở cột unit"),
        _c("unit", "string", nullable=True, description="Đơn vị của value (s, bytes, count, ...)"),
        _c("config", "string", nullable=True, description="Cấu hình đo, dạng JSON"),
        _c("run_ts", "timestamp", description="Lúc chạy (UTC)"),
    ),
    primary_key=("suite", "run_id", "case", "metric"),
    description="Số đo benchmark",
)

ALL_SCHEMAS: tuple[TableSchema, ...] = (
    INTRADAY_PRICES_TOPIC,
    MARKET_NEWS_TOPIC,
    RAW_DAILY_OHLCV,
    RAW_FOREIGN_FLOW,
    RAW_COMPANY_PROFILE,
    RAW_MACRO_DAILY,
    RAW_INTRADAY_HISTORY,
    RAW_INTRADAY_PRICES,
    RAW_MARKET_NEWS,
    CLEAN_DAILY_OHLCV,
    CLEAN_FOREIGN_FLOW,
    CLEAN_COMPANY_PROFILE,
    CLEAN_MACRO_DAILY,
    CLEAN_INTRADAY_1M,
    CLEAN_MARKET_NEWS,
    CLEAN_TRADING_CALENDAR,
    CURATED_MARKET_DAILY,
    CURATED_SYMBOL_DAILY_FEATURES,
    CURATED_DQ_REPORT,
    CURATED_ML_RESULTS,
    CURATED_ML_LEAKAGE_GUARD,
    CURATED_BENCHMARK_RESULTS,
)

_INDEX = {(s.layer, s.name): s for s in ALL_SCHEMAS}
if len(_INDEX) != len(ALL_SCHEMAS):
    raise RuntimeError("Trùng (layer, name) trong ALL_SCHEMAS")


def get_schema(layer: str, name: str) -> TableSchema:
    """Lấy schema theo (layer, name); KeyError nếu không có."""
    try:
        return _INDEX[(layer, name)]
    except KeyError:
        raise KeyError(f"Không có schema {layer}.{name}") from None
