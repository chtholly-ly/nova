# copy_recent_data.py
# -*- coding: utf-8 -*-

import os
import pandas as pd


def copy_recent_data(
    input_path="dataset/toy_dataset.csv",
    output_path="dataset/recent_interaction.csv",
    recent_size=50000
):
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"找不到输入文件: {input_path}")

    df = pd.read_csv(input_path)

    print(f"原始数据量: {len(df)}")

    # 如果有时间字段，就先按时间排序
    time_col = None
    for col in ["p_date", "exposed_time", "timestamp"]:
        if col in df.columns:
            time_col = col
            break

    if time_col:
        df = df.sort_values(time_col).reset_index(drop=True)
        print(f"已按时间字段排序: {time_col}")
    else:
        print("未发现时间字段，直接从文件尾部复制数据")

    # 直接取最后 recent_size 条
    recent_df = df.tail(recent_size).copy()

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    recent_df.to_csv(output_path, index=False, encoding="utf-8-sig")

    print(f"已生成最近数据文件: {output_path}")
    print(f"最近数据量: {len(recent_df)}")


if __name__ == "__main__":
    copy_recent_data(
        input_path="dataset/toy_dataset.csv",
        output_path="dataset/recent_interaction.csv",
        recent_size=50000
    )