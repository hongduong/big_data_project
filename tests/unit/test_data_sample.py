"""data_sample/ (V12): dưới 10MB, mọi file có trong bảng sha256 của README và khớp hash."""

import hashlib
import re
from pathlib import Path

GOC = Path(__file__).resolve().parents[2] / "data_sample"
GIOI_HAN = 10 * 1024 * 1024


def _hash_trong_readme() -> dict[str, str]:
    text = (GOC / "README.md").read_text(encoding="utf-8")
    return dict(
        (path, digest) for digest, path in re.findall(r"^([0-9a-f]{64})  (\S+)$", text, re.M)
    )


def _file_mau() -> list[Path]:
    return sorted(p for p in (GOC / "raw").rglob("*") if p.is_file())


def test_tong_dung_luong_duoi_10mb():
    assert sum(p.stat().st_size for p in GOC.rglob("*") if p.is_file()) < GIOI_HAN


def test_moi_file_co_trong_readme_va_khop_hash():
    hashes = _hash_trong_readme()
    files = {p.relative_to(GOC / "raw").as_posix(): p for p in _file_mau()}
    assert files, "data_sample/raw trống"
    assert set(files) == set(hashes)
    for rel, p in files.items():
        assert hashlib.sha256(p.read_bytes()).hexdigest() == hashes[rel], rel
