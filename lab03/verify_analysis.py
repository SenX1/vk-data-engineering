import json
from common import BUCKET, ROOT, SEGMENT_KEY
from duckdb_job import connect


def main():
    expected = json.loads((ROOT / "results/analysis.json").read_text(encoding="utf-8"))
    con = connect()
    con.execute(
        f"""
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
            ) AS skills,
            try_cast(salary_from AS DOUBLE) AS lower_bound,
            try_cast(salary_to AS DOUBLE) AS upper_bound
        FROM read_csv(
            's3://{BUCKET}/{SEGMENT_KEY}',
            header=true,
            all_varchar=true
        )
    """
    )
    con.execute(
        """
        CREATE TEMP VIEW checked AS
        SELECT *,
            CASE
                WHEN currency IN ('RUR', 'RUB') AND lower(gross) = 'false'
                    AND (lower_bound IS NOT NULL OR upper_bound IS NOT NULL)
                    AND (
                        lower_bound IS NULL
                        OR (lower_bound > 0 AND isfinite(lower_bound))
                    )
                    AND (
                        upper_bound IS NULL
                        OR (upper_bound > 0 AND isfinite(upper_bound))
                    )
                    AND (
                        lower_bound IS NULL OR upper_bound IS NULL
                        OR lower_bound <= upper_bound
                    )
                THEN CASE
                    WHEN lower_bound IS NOT NULL AND upper_bound IS NOT NULL
                        THEN (lower_bound + upper_bound) / 2
                    ELSE coalesce(lower_bound, upper_bound)
                END
                ELSE NULL
            END AS pay
        FROM php
        """
    )
    actual = con.execute(
        "SELECT count(*), count(pay), median(pay) FROM checked"
    ).fetchone()
    assert actual == (
        expected["php_rows"],
        expected["salary_rows"],
        expected["overall_median"],
    )
    checks = 0
    for region in expected["regions"]:
        r = con.execute(
            "SELECT count(*), count(pay), median(pay) FROM checked WHERE area=?",
            [region["region"]],
        ).fetchone()
        assert r == (region["vacancies"], region["salary_vacancies"], region["median"])
        checks += 1
        for rows in region["top"].values():
            for item in rows:
                result = con.execute(
                    "SELECT count(*), count(pay) FROM checked "
                    "WHERE area=? AND list_has_all(skills,?)",
                    [region["region"], item["skills"]],
                ).fetchone()
                assert result == (item["vacancies"], item["salary_vacancies"])
                checks += 1
    for groups in expected["effects"].values():
        for direction in ["positive", "negative"]:
            for row in groups[direction]:
                for field, count_field, median_field, all_field in [
                    ("skills", "salary_vacancies", "median", "all_vacancies"),
                    (
                        "base_skills",
                        "base_salary_vacancies",
                        "base_median",
                        "base_all_vacancies",
                    ),
                ]:
                    result = con.execute(
                        "SELECT count(*), count(pay), median(pay) FROM checked "
                        "WHERE list_has_all(skills,?)",
                        [row[field]],
                    ).fetchone()
                    assert result == (
                        row[all_field],
                        row[count_field],
                        row[median_field],
                    )
                    checks += 1
    out = {
        "independent_sql_checks": checks,
        "all_passed": True,
        "php_rows": actual[0],
        "salary_rows": actual[1],
        "median": actual[2],
    }
    (ROOT / "evidence/analysis-verification.json").write_text(json.dumps(out, indent=2))
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
