"""Tên ngành ICB cấp 2 (supersector) cho `company_profile.icb_code`. Thuần Python.

`icb_code` trong clean company_profile là mã ICB cấp 2 từ VNDirect (4 chữ số, ví dụ "8300").
Bảng tên dưới đây là danh sách ICB cấp 2 CHUẨN, VIẾT TAY: tên ngành không được lưu khi tải bảng
nguồn. Ba mã 0500, 1300, 9500 đã được đối chiếu thấy khớp với nguồn; các mã còn lại chưa đối chiếu.
Muốn lấy tên từ nguồn chỉ cần 1 request tới VNDirect, nhưng chưa làm.

Mã không có trong bảng hoặc null -> `Không rõ`.
"""

from __future__ import annotations

UNKNOWN_INDUSTRY = "Không rõ"

ICB_SUPERSECTORS: dict[str, str] = {
    "0500": "Dầu khí",
    "1300": "Hóa chất",
    "1700": "Tài nguyên cơ bản",
    "2300": "Xây dựng và vật liệu",
    "2700": "Hàng và dịch vụ công nghiệp",
    "3300": "Ô tô và phụ tùng",
    "3500": "Thực phẩm và đồ uống",
    "3700": "Hàng cá nhân và gia dụng",
    "4500": "Y tế",
    "5300": "Bán lẻ",
    "5500": "Truyền thông",
    "5700": "Du lịch và giải trí",
    "6500": "Viễn thông",
    "7500": "Điện, nước và xăng dầu khí đốt",
    "8300": "Ngân hàng",
    "8500": "Bảo hiểm",
    "8600": "Bất động sản",
    "8700": "Dịch vụ tài chính",
    "9500": "Công nghệ thông tin",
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
