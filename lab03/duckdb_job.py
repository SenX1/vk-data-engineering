import collections
import json
import os
import sys

from common import (
    BUCKET,
    FIELDS,
    PATTERN,
    RAW_KEY,
    ROOT,
    credentials,
    save_counts,
    summary,
)
import duckdb


def connect():
    connection = duckdb.connect()
    connection.execute("SET threads=4; SET memory_limit='2GB'; LOAD httpfs;")
    access_key, secret_key = credentials()
    endpoint = os.environ.get("S3_ENDPOINT", "http://127.0.0.1:19000")
    endpoint = endpoint.split("://", 1)[-1]

    def quote(value):
        return "'" + value.replace("'", "''") + "'"

    connection.execute(
        f"""
        CREATE SECRET rustfs (
            TYPE s3,
            KEY_ID {quote(access_key)},
            SECRET {quote(secret_key)},
            REGION 'us-east-1',
            ENDPOINT {quote(endpoint)},
            URL_STYLE 'path',
            USE_SSL false
        )
    """
    )
    return connection


def prepare(connection, optimized=False):
    projection = ", ".join(FIELDS) if optimized else "*"
    connection.execute(
        f"""
        CREATE TEMP TABLE raw AS
        SELECT {projection}
        FROM read_csv(
            's3://{BUCKET}/{RAW_KEY}',
            header=true,
            all_varchar=true,
            sample_size=-1,
            null_padding=false
        )
    """
    )

    query = f"""
        CREATE TEMP TABLE php AS
        SELECT *,
            list_sort(
                list_distinct(
                    list_filter(
                        list_transform(
                            string_split(coalesce(key_skills, ''), ';'),
                            lambda skill: lower(trim(skill))
                        ),
                        lambda skill: skill <> ''
                    )
                )
            ) AS skills
        FROM raw
        WHERE role = 'Программист, разработчик'
          AND regexp_matches(lower(name), $pattern${PATTERN}$pattern$)
    """
    connection.execute(query)
    return query


def query_for(stack_size):
    indexes = ["a", "b", "c"][:stack_size]
    selected_skills = [
        f"p.skills[{index}] AS skill{position}"
        for position, index in enumerate(indexes, start=1)
    ]
    fields = ",\n            ".join(selected_skills)
    joins = ["CROSS JOIN range(1, len(p.skills) + 1) x(a)"]

    if stack_size >= 2:
        joins.append("CROSS JOIN range(a + 1, len(p.skills) + 1) y(b)")
    if stack_size >= 3:
        joins.append("CROSS JOIN range(b + 1, len(p.skills) + 1) z(c)")

    joined_ranges = "\n        ".join(joins)
    sort_columns = ", ".join(f"skill{index}" for index in range(1, stack_size + 1))
    return f"""
        SELECT
            {fields},
            count(*) AS vacancies
        FROM php p
        {joined_ranges}
        GROUP BY ALL
        ORDER BY {sort_columns}
    """


def run(optimized=False):
    connection = connect()
    filter_sql = prepare(connection, optimized)
    counts = collections.Counter()
    (ROOT / "filter.sql").write_text(filter_sql + ";\n", encoding="utf-8")
    queries = []

    for stack_size in (1, 2, 3):
        query = query_for(stack_size)
        queries.append(query + ";")
        for row in connection.execute(query).fetchall():
            counts[(stack_size, *row[:-1])] = row[-1]

    (ROOT / "frequencies.sql").write_text("\n\n".join(queries), encoding="utf-8")
    stats = {
        "method": "duckdb-optimized" if optimized else "duckdb",
        "read_rows": connection.execute("SELECT count(*) FROM raw").fetchone()[0],
        "selected_rows": connection.execute("SELECT count(*) FROM php").fetchone()[0],
        "with_skills": connection.execute(
            "SELECT count(*) FROM php WHERE len(skills) > 0"
        ).fetchone()[0],
        "counts": summary(counts),
        "duckdb_version": duckdb.__version__,
    }
    connection.close()
    return counts, stats


if __name__ == "__main__":
    optimized = "--optimized" in sys.argv
    counts, stats = run(optimized)
    method = stats["method"]
    save_counts(counts, method)

    output_path = ROOT / "evidence" / f"{method}.json"
    stats_json = json.dumps(stats, ensure_ascii=False, indent=2)
    output_path.write_text(stats_json, encoding="utf-8")
    print(stats_json, flush=True)
