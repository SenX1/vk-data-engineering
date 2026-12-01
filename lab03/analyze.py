import collections
import csv
import io
import json
import math
import statistics

from common import (
    BUCKET,
    REGIONS,
    ROOT,
    SEGMENT_KEY,
    client,
    combos,
    matches,
    skills,
    summary,
)

MIN_SALARY_COUNT = 30
TOP_COUNT = 5


def salary(row, audit):
    if row["currency"] not in ("RUR", "RUB"):
        audit["not_rubles"] += 1
        return None

    if row["gross"].lower() != "false":
        audit["not_net"] += 1
        return None

    try:
        salary_from = float(row["salary_from"]) if row["salary_from"] else None
        salary_to = float(row["salary_to"]) if row["salary_to"] else None
    except ValueError:
        audit["invalid_salary"] += 1
        return None

    invalid_bound = any(
        value is not None and (not math.isfinite(value) or value <= 0)
        for value in (salary_from, salary_to)
    )
    reversed_range = (
        salary_from is not None and salary_to is not None and salary_from > salary_to
    )
    if invalid_bound or reversed_range:
        audit["invalid_salary"] += 1
        return None

    if salary_from is None and salary_to is None:
        audit["missing_bounds"] += 1
        return None

    if salary_from is not None and salary_to is not None:
        audit["both_bounds"] += 1
        return (salary_from + salary_to) / 2

    audit["one_bound"] += 1
    return salary_from if salary_from is not None else salary_to


def calculate_salary_effects(frequencies, salaries):
    effects = {}

    for stack_size in (2, 3):
        comparisons = []

        for combination, salary_values in salaries.items():
            if combination[0] != stack_size:
                continue
            if len(salary_values) < MIN_SALARY_COUNT:
                continue

            possible_bases = [
                (stack_size - 1, *base)
                for base in combos(combination[1:], stack_size - 1)
            ]
            base = min(
                possible_bases,
                key=lambda item: (-frequencies[item], item),
            )
            if len(salaries[base]) < MIN_SALARY_COUNT:
                continue

            combination_median = statistics.median(salary_values)
            base_median = statistics.median(salaries[base])
            difference = combination_median - base_median

            comparisons.append(
                {
                    "skills": list(combination[1:]),
                    "all_vacancies": frequencies[combination],
                    "salary_vacancies": len(salary_values),
                    "median": combination_median,
                    "base_skills": list(base[1:]),
                    "base_all_vacancies": frequencies[base],
                    "base_salary_vacancies": len(salaries[base]),
                    "base_median": base_median,
                    "delta_rub": difference,
                    "delta_percent": round(100 * difference / base_median, 2),
                }
            )

        positive = [item for item in comparisons if item["delta_rub"] > 0]
        negative = [item for item in comparisons if item["delta_rub"] < 0]
        positive.sort(
            key=lambda item: (
                -item["delta_rub"],
                -item["salary_vacancies"],
                item["skills"],
            )
        )
        negative.sort(
            key=lambda item: (
                item["delta_rub"],
                -item["salary_vacancies"],
                item["skills"],
            )
        )

        effects[str(stack_size)] = {
            "positive": positive[:TOP_COUNT],
            "negative": negative[:TOP_COUNT],
            "eligible_combinations": len(comparisons),
        }

    return effects


def build_region_summary(region_counts, regional, regional_salaries, regional_paid):
    regions = []

    for region in REGIONS:
        top = {}

        for stack_size in (1, 2, 3):
            region_combinations = [
                (combination, count)
                for combination, count in regional[region].items()
                if combination[0] == stack_size
            ]
            region_combinations.sort(key=lambda item: (-item[1], item[0]))
            top[str(stack_size)] = [
                {
                    "skills": list(combination[1:]),
                    "vacancies": count,
                    "share_percent": round(100 * count / region_counts[region], 2),
                    "salary_vacancies": regional_paid[region][combination],
                }
                for combination, count in region_combinations[:TOP_COUNT]
            ]

        salary_values = regional_salaries[region]
        regions.append(
            {
                "region": region,
                "vacancies": region_counts[region],
                "salary_vacancies": len(salary_values),
                "median": statistics.median(salary_values) if salary_values else None,
                "counts": summary(regional[region]),
                "top": top,
            }
        )

    return regions


def write_salary_effects(effects):
    output_path = ROOT / "results/salary_effects.csv"

    with output_path.open("w", encoding="utf-8-sig", newline="") as output_file:
        writer = csv.writer(output_file)
        writer.writerow(
            [
                "stack_size",
                "direction",
                "skills",
                "salary_vacancies",
                "median",
                "base_skills",
                "base_median",
                "delta_rub",
                "delta_percent",
            ]
        )

        for stack_size, groups in effects.items():
            for direction in ("positive", "negative"):
                for item in groups[direction]:
                    writer.writerow(
                        [
                            stack_size,
                            direction,
                            " + ".join(item["skills"]),
                            item["salary_vacancies"],
                            item["median"],
                            " + ".join(item["base_skills"]),
                            item["base_median"],
                            item["delta_rub"],
                            item["delta_percent"],
                        ]
                    )


def write_regional_results(regional, regional_combination_salaries):
    for stack_size in (1, 2, 3):
        output_path = ROOT / "results" / f"regions_skills_{stack_size}.csv"

        with output_path.open("w", encoding="utf-8-sig", newline="") as output_file:
            writer = csv.writer(output_file)
            skill_columns = [f"skill{index}" for index in range(1, stack_size + 1)]
            writer.writerow(
                [
                    "region",
                    *skill_columns,
                    "vacancies",
                    "salary_vacancies",
                    "median",
                ]
            )

            for region in REGIONS:
                for combination, count in sorted(regional[region].items()):
                    if combination[0] != stack_size:
                        continue

                    salary_values = regional_combination_salaries[region][combination]
                    writer.writerow(
                        [
                            region,
                            *combination[1:],
                            count,
                            len(salary_values),
                            statistics.median(salary_values) if salary_values else "",
                        ]
                    )


def main():
    s3_client = client()
    response = s3_client.get_object(Bucket=BUCKET, Key=SEGMENT_KEY)
    stream = io.TextIOWrapper(response["Body"], encoding="utf-8-sig", newline="")

    frequencies = collections.Counter()
    salaries = collections.defaultdict(list)
    regional = collections.defaultdict(collections.Counter)
    regional_salaries = collections.defaultdict(list)
    regional_combination_salaries = collections.defaultdict(
        lambda: collections.defaultdict(list)
    )
    regional_paid = collections.defaultdict(collections.Counter)
    region_counts = collections.Counter()
    audit = collections.Counter()
    all_salaries = []
    row_count = 0
    with_skills = 0

    for row in csv.DictReader(stream):
        assert matches(row)
        row_count += 1
        region = row["area"]
        region_counts[region] += 1
        stack = skills(row["key_skills"])
        with_skills += bool(stack)
        pay = salary(row, audit)

        if pay is not None:
            all_salaries.append(pay)
            regional_salaries[region].append(pay)

        for stack_size in (1, 2, 3):
            for group in combos(stack, stack_size):
                combination = (stack_size, *group)
                frequencies[combination] += 1
                regional[region][combination] += 1

                if pay is not None:
                    salaries[combination].append(pay)
                    regional_paid[region][combination] += 1
                    if region in REGIONS:
                        regional_combination_salaries[region][combination].append(pay)

    stream.close()

    effects = calculate_salary_effects(frequencies, salaries)
    regions = build_region_summary(
        region_counts, regional, regional_salaries, regional_paid
    )
    result = {
        "php_rows": row_count,
        "with_skills": with_skills,
        "salary_rows": len(all_salaries),
        "overall_median": statistics.median(all_salaries),
        "salary_audit": dict(audit),
        "salary_min_support": MIN_SALARY_COUNT,
        "effects": effects,
        "regions": regions,
    }

    result_json = json.dumps(result, ensure_ascii=False, indent=2)
    (ROOT / "results/analysis.json").write_text(result_json, encoding="utf-8")
    write_salary_effects(effects)
    write_regional_results(regional, regional_combination_salaries)
    print(result_json, flush=True)


if __name__ == "__main__":
    main()
