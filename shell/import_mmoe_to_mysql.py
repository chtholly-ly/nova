#!/usr/bin/env python
"""Import prepared MMoE CSV files into MySQL.

This script enables server-side local_infile, creates the target tables, then
uses PyMySQL's LOCAL INFILE support to import CSV files quickly.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pymysql


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_IMPORT_DIR = ROOT / "database" / "mmoe_import"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=3306)
    parser.add_argument("--user", default="root")
    parser.add_argument("--password", required=True)
    parser.add_argument("--database", default="flink-video")
    parser.add_argument("--import-dir", type=Path, default=DEFAULT_IMPORT_DIR)
    parser.add_argument("--skip-truncate", action="store_true")
    args = parser.parse_args()

    import_dir = args.import_dir.resolve()
    category_file = import_dir / "mmoe_categories.csv"
    interaction_file = import_dir / "mmoe_interactions_train.csv"
    holdout_file = import_dir / "mmoe_interactions_holdout_1000.csv"

    for path in [category_file, interaction_file, holdout_file]:
        if not path.exists():
            raise FileNotFoundError(path)

    conn = connect(args, database=None)
    try:
        with conn.cursor() as cur:
            cur.execute("SET GLOBAL local_infile = 1")
            cur.execute(f"CREATE DATABASE IF NOT EXISTS `{args.database}` DEFAULT CHARSET utf8mb4")
    finally:
        conn.close()

    conn = connect(args, database=args.database)
    try:
        with conn.cursor() as cur:
            create_tables(cur)
            if not args.skip_truncate:
                print("清空旧数据...")
                cur.execute("TRUNCATE TABLE mmoe_categories")
                cur.execute("TRUNCATE TABLE mmoe_interactions")

            print("导入 mmoe_categories...")
            cur.execute(load_categories_sql(category_file))
            conn.commit()

            print("导入 mmoe_interactions，这个文件很大，请耐心等...")
            cur.execute(load_interactions_sql(interaction_file))
            conn.commit()

            cur.execute("SELECT COUNT(*) FROM mmoe_categories")
            category_count = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM mmoe_interactions")
            interaction_count = cur.fetchone()[0]

        print("导入完成")
        print(f"mmoe_categories 行数: {category_count}")
        print(f"mmoe_interactions 行数: {interaction_count}")
        print(f"最后 1000 条保留文件: {holdout_file}")
    finally:
        conn.close()


def connect(args: argparse.Namespace, database: str | None):
    return pymysql.connect(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
        database=database,
        charset="utf8mb4",
        autocommit=True,
        local_infile=True,
        read_timeout=3600,
        write_timeout=3600,
    )


def create_tables(cur) -> None:
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS mmoe_categories (
          category_level INT,
          category_id BIGINT PRIMARY KEY,
          category_name_cn VARCHAR(255),
          parent_id BIGINT,
          root_id BIGINT,
          category_name_en VARCHAR(255)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """
    )
    cur.execute(
        """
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
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """
    )


def load_categories_sql(path: Path) -> str:
    return f"""
        LOAD DATA LOCAL INFILE '{mysql_path(path)}'
        INTO TABLE mmoe_categories
        CHARACTER SET utf8mb4
        FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"'
        LINES TERMINATED BY '\\n'
        IGNORE 1 LINES
        (category_level, category_id, category_name_cn, parent_id, root_id, category_name_en)
    """


def load_interactions_sql(path: Path) -> str:
    return f"""
        LOAD DATA LOCAL INFILE '{mysql_path(path)}'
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
          hate = IF(LOWER(@hate) IN ('true','1','t','yes'), 1, 0)
    """


def mysql_path(path: Path) -> str:
    return str(path.resolve()).replace("\\", "/").replace("'", "\\'")


if __name__ == "__main__":
    main()
