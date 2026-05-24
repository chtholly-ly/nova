from __future__ import annotations

import csv
import sys
from pathlib import Path
from typing import Optional, Tuple


# 直接在这里填写你的 CSV 文件路径
CSV_FILE = Path(r"D:\转移\文档\python web\recommender system\KuaiRand-27K\data\video_features_basic_27k.csv")


def read_csv_header_and_first_row(file_path: Path, encoding: str = "utf-8-sig") -> Tuple[Optional[list[str]], Optional[list[str]]]:
    """Read the header and the first data row from a CSV file.

    Returns:
        (header, first_row)
        - (None, None): file is empty
        - (header, None): file has header only
        - (header, first_row): normal case
    """
    with file_path.open("r", encoding=encoding, newline="") as f:
        reader = csv.reader(f)

        try:
            header = next(reader)
        except StopIteration:
            return None, None

        try:
            first_row = next(reader)
        except StopIteration:
            first_row = None

        return header, first_row


def main() -> int:
    file_path = CSV_FILE

    if not file_path.exists():
        print(f"错误：文件不存在 -> {file_path}", file=sys.stderr)
        return 1

    try:
        header, first_row = read_csv_header_and_first_row(file_path)
    except UnicodeDecodeError:
        print(
            "错误：无法使用编码 utf-8-sig 读取文件。\n"
            "你可以把 read_csv_header_and_first_row(..., encoding=\"gbk\") 再试一次。",
            file=sys.stderr,
        )
        return 2
    except Exception as exc:
        print(f"错误：读取失败 -> {exc}", file=sys.stderr)
        return 3

    if header is None:
        print("CSV 文件为空")
        return 0

    print("表头：", header)
    if first_row is None:
        print("第一行数据：无（文件只有表头）")
    else:
        print("第一行数据：", first_row)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

