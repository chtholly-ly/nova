#!/usr/bin/env python
"""Prepare MMoE CSV files and MySQL import SQL.

It keeps the last N interaction rows out of MySQL so they can be replayed later
as simulated real-time incremental-training and prediction data.
"""

from __future__ import annotations

import argparse
import csv
import shutil
import sys
from collections import deque
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DATASET = ROOT / "models" / "MMoE" / "dataset"
DEFAULT_OUTPUT = ROOT / "database" / "mmoe_import"

try:
    csv.field_size_limit(sys.maxsize)
except OverflowError:
    csv.field_size_limit(2**31 - 1)


INTERACTION_COLUMNS = [
    "user_id",
    "pid",
    "author_id",
    "category_id",
    "category_level",
    "parent_id",
    "root_id",
    "exposed_time",
    "author_fans_count",
    "watch_time",
    "duration",
    "cvm_like",
    "click",
    "comment",
    "follow",
    "collect",
    "forward",
    "hate",
    "tag_name",
    "title",
    "p_hour",
    "p_date",
    "gender",
    "age",
    "mod_price",
    "fre_city",
    "fre_community_type",
    "fre_city_level",
]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset-dir", type=Path, default=DEFAULT_DATASET)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--holdout-rows", type=int, default=1000)
    args = parser.parse_args()

    dataset_dir = args.dataset_dir.resolve()
    output_dir = args.output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    interaction = dataset_dir / "interaction.csv"
    categories = dataset_dir / "categories_cn_en.csv"
    train_file = output_dir / "mmoe_interactions_train.csv"
    holdout_file = output_dir / "mmoe_interactions_holdout_1000.csv"
    category_file = output_dir / "mmoe_categories.csv"
    sql_file = output_dir / "mmoe_mysql_schema_and_import.sql"

    split_interactions(interaction, train_file, holdout_file, args.holdout_rows)
    shutil.copyfile(categories, category_file)
    write_sql(sql_file, train_file, holdout_file, category_file)

    print("准备完成")
    print(f"入库交互数据: {train_file}")
    print(f"保留实时模拟数据: {holdout_file}")
    print(f"分类数据: {category_file}")
    print(f"MySQL SQL: {sql_file}")


def split_interactions(source: Path, train_file: Path, holdout_file: Path, holdout_rows: int) -> None:
    tail: deque[list[str]] = deque(maxlen=holdout_rows)
    total = 0
    train_rows = 0

    with source.open("r", encoding="utf-8", newline="") as src, train_file.open("w", encoding="utf-8", newline="") as train:
        reader = csv.reader(src)
        writer = csv.writer(train, lineterminator="\n")
        header = next(reader)
        if header != INTERACTION_COLUMNS:
            raise ValueError(f"interaction.csv 表头不符合预期: {header}")
        writer.writerow(header)

        for row in reader:
            total += 1
            if len(tail) == holdout_rows:
                writer.writerow(tail.popleft())
                train_rows += 1
            tail.append(row)

    with holdout_file.open("w", encoding="utf-8", newline="") as holdout:
        writer = csv.writer(holdout, lineterminator="\n")
        writer.writerow(INTERACTION_COLUMNS)
        writer.writerows(tail)

    print(f"interaction 总行数: {total}")
    print(f"入库行数: {train_rows}")
    print(f"保留行数: {len(tail)}")


def write_sql(sql_file: Path, train_file: Path, holdout_file: Path, category_file: Path) -> None:
    train_path = mysql_path(train_file)
    category_path = mysql_path(category_file)
    holdout_path = mysql_path(holdout_file)
    sql_file.write_text(
        f"""USE `flink-video`;

CREATE TABLE IF NOT EXISTS mmoe_categories (
  category_level INT,
  category_id BIGINT PRIMARY KEY,
  category_name_cn VARCHAR(255),
  parent_id BIGINT,
  root_id BIGINT,
  category_name_en VARCHAR(255)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS mmoe_interactions (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  user_id BIGINT,
  pid BIGINT,
  author_id BIGINT,
  category_id BIGINT,
  category_level INT,
  parent_id BIGINT,
  root_id BIGINT,
  exposed_time BIGINT,
  author_fans_count BIGINT,
  watch_time DOUBLE,
  duration DOUBLE,
  cvm_like TINYINT,
  click TINYINT,
  comment TINYINT,
  follow TINYINT,
  collect TINYINT,
  forward TINYINT,
  hate TINYINT,
  tag_name TEXT,
  title TEXT,
  p_hour INT,
  p_date INT,
  gender VARCHAR(16),
  age INT,
  mod_price DOUBLE,
  fre_city VARCHAR(128),
  fre_community_type VARCHAR(128),
  fre_city_level VARCHAR(128),
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  KEY idx_mmoe_user (user_id),
  KEY idx_mmoe_pid (pid),
  KEY idx_mmoe_category (category_id),
  KEY idx_mmoe_date_hour (p_date, p_hour)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

TRUNCATE TABLE mmoe_categories;
TRUNCATE TABLE mmoe_interactions;

LOAD DATA LOCAL INFILE '{category_path}'
INTO TABLE mmoe_categories
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\\n'
IGNORE 1 LINES
(category_level, category_id, category_name_cn, parent_id, root_id, category_name_en);

LOAD DATA LOCAL INFILE '{train_path}'
INTO TABLE mmoe_interactions
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\\n'
IGNORE 1 LINES
(user_id, pid, author_id, category_id, category_level, parent_id, root_id,
 exposed_time, author_fans_count, watch_time, duration,
 @cvm_like, @click, @comment, @follow, @collect, @forward, @hate,
 tag_name, title, p_hour, p_date, gender, age, mod_price,
 fre_city, fre_community_type, fre_city_level)
SET
  cvm_like = IF(LOWER(@cvm_like) IN ('true','1','t','yes'), 1, 0),
  click = IF(LOWER(@click) IN ('true','1','t','yes'), 1, 0),
  comment = IF(LOWER(@comment) IN ('true','1','t','yes'), 1, 0),
  follow = IF(LOWER(@follow) IN ('true','1','t','yes'), 1, 0),
  collect = IF(LOWER(@collect) IN ('true','1','t','yes'), 1, 0),
  forward = IF(LOWER(@forward) IN ('true','1','t','yes'), 1, 0),
  hate = IF(LOWER(@hate) IN ('true','1','t','yes'), 1, 0);

SELECT COUNT(*) AS mmoe_categories_count FROM mmoe_categories;
SELECT COUNT(*) AS mmoe_interactions_count FROM mmoe_interactions;

-- 最后 1000 条不入库，保留给实时增量训练和预测模拟：
-- {holdout_path}
""",
        encoding="utf-8",
    )


def mysql_path(path: Path) -> str:
    return str(path.resolve()).replace("\\", "/").replace("'", "\\'")


if __name__ == "__main__":
    main()
