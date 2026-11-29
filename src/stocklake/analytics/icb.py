"""Tên ngành ICB cấp 2 (supersector) cho `company_profile.icb_code`. Thuần Python.

`icb_code` trong clean company_profile là mã ICB cấp 2 từ VNDirect (4 chữ số, ví dụ "8300").
Bảng tên dưới đây chép từ trường `vietnameseName` của VNDirect `/v4/industry_classification`
(industryLevel 2, 1 request ngày 29/11/2026, 19 ngành); tên ngành không được lưu khi tải bảng nguồn
nên giữ ở đây. Bỏ khoảng trắng thừa cuối tên (nguồn trả `Ôtô & linh kiện phụ tùng ` có dấu cách).

Mã không có trong bảng hoặc null -> `Không rõ`.
"""

from __future__ import annotations

UNKNOWN_INDUSTRY = "Không rõ"

ICB_SUPERSECTORS: dict[str, str] = {
    "0500": "Dầu khí",
    "1300": "Hóa chất",
    "1700": "Tài nguyên",
    "2300": "Xây dựng & Vật liệu",
    "2700": "Hàng hóa và dịch vụ công nghiệp",
    "3300": "Ôtô & linh kiện phụ tùng",
    "3500": "Thực phẩm & Đồ uống",
    "3700": "Đồ dùng cá nhân và đồ gia dụng",
    "4500": "Y tế",
    "5300": "Dịch vụ bán lẻ",
    "5500": "Phương tiện truyền thông",
    "5700": "Du lịch & Giải trí",
    "6500": "Viễn thông",
    "7500": "Dịch vụ tiện ích",
    "8300": "Ngân hàng",
    "8500": "Bảo hiểm",
    "8600": "Bất động sản",
    "8700": "Dịch vụ tài chính",
    "9500": "Công nghệ",
}


def industry_name(code: object) -> str:
    """Tên ngành của mã ICB cấp 2; null, rỗng hoặc mã lạ -> `Không rõ`.

    Bỏ khoảng trắng hai đầu; mã số nguyên 3 chữ số trở xuống được đệm 0 cho đủ 4 ("500" -> "0500").
    """
    if code is None:
        return UNKNOWN_INDUSTRY
    text = str(code).strip()
    if text.isdigit():
        text = text.zfill(4)
    return ICB_SUPERSECTORS.get(text, UNKNOWN_INDUSTRY)
