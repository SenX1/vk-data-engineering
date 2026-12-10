"""Independent CSV reference for the Spark and Iceberg calculations."""

import argparse
import csv
import datetime as dt
import itertools
import json
import math
import re
import statistics
from collections import Counter, defaultdict
from pathlib import Path


ROOT = Path(__file__).resolve().parent
PHP = re.compile(r"(^|[^a-zа-яё0-9])php([0-9]+(\.[0-9]+)*)?([^a-zа-яё0-9]|$)", re.I)


def salary_values(row, audit):
    """Keep the old net-only value and the new converted value separately."""
    if row["currency"] not in ("RUR", "RUB"):
        audit["non_ruble_salary"] += 1
        return None, None

    try:
        bounds = [
            float(row[name]) if row[name] else None
            for name in ("salary_from", "salary_to")
        ]
    except ValueError:
        audit["salary_parse_error"] += 1
        return None, None

    low, high = bounds
    if any(
        value is not None and (not math.isfinite(value) or value <= 0)
        for value in bounds
    ):
        audit["invalid_salary_bound"] += 1
        return None, None
    if low is not None and high is not None and low > high:
        audit["reversed_salary_bounds"] += 1
        return None, None
    present = [value for value in bounds if value is not None]
    if not present:
        audit["salary_missing_bounds"] += 1
        return None, None

    amount = statistics.mean(present)
    gross = row["gross"].lower()
    previous = amount if gross == "false" else None
    if gross == "true":
        amount *= 0.87
        audit["gross_converted"] += 1
    elif gross != "false":
        audit["unknown_gross"] += 1
        return previous, None

    if not 10_000 <= amount <= 2_000_000:
        audit["salary_outside_range"] += 1
        return previous, None
    audit["net_salary_available"] += 1
    return previous, amount


def median_or_none(values, threshold):
    return statistics.median(values) if len(values) >= threshold else None


def build_reference(path, as_of):
    csv.field_size_limit(16 * 1024 * 1024)
    counts = Counter()
    old_salaries = defaultdict(list)
    new_salaries = defaultdict(list)
    quality = Counter()
    source_rows = selected_rows = 0
    months = Counter()
    currencies = Counter()
    identifiers = Counter()
    total_old_salaries = []
    total_new_salaries = []

    with path.open(encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source):
            source_rows += 1
            if row["role"] != "Программист, разработчик" or not PHP.search(
                row["name"].lower()
            ):
                continue
            selected_rows += 1
            identifiers[row["vacancy_id"]] += 1
            currencies[row["currency"] or "missing"] += 1

            # Missing key fields make identification or segment verification unreliable.
            if not all(
                row[name].strip()
                for name in ("vacancy_id", "name", "role", "published_at")
            ):
                quality["missing_required_fields"] += 1
            try:
                int(row["vacancy_id"])
            except ValueError:
                quality["invalid_vacancy_id"] += 1
            try:
                published = dt.date.fromisoformat(row["published_at"])
                months[published.strftime("%Y-%m")] += 1
                if published > as_of:
                    quality["future_publication"] += 1
            except ValueError:
                quality["invalid_publication_date"] += 1

            stack = tuple(
                sorted(
                    {
                        item.strip(" ").lower()
                        for item in row["key_skills"].split(";")
                        if item.strip(" ")
                    }
                )
            )
            if stack:
                quality["with_skills"] += 1
            else:
                quality["without_skills"] += 1
            if any(
                not value or value != value.lower() or value != value.strip(" ")
                for value in stack
            ):
                quality["invalid_normalized_skills"] += 1

            old_salary, new_salary = salary_values(row, quality)
            if old_salary is not None:
                total_old_salaries.append(old_salary)
            if new_salary is not None:
                total_new_salaries.append(new_salary)

            for size in (1, 2, 3):
                for skills in itertools.combinations(stack, size):
                    key = (size, *skills)
                    counts[key] += 1
                    if old_salary is not None:
                        old_salaries[key].append(old_salary)
                    if new_salary is not None:
                        new_salaries[key].append(new_salary)

    quality["duplicate_vacancy_id_rows"] = sum(v - 1 for v in identifiers.values())
    top = {}
    by_size = {}
    for size in (1, 2, 3):
        selected = [(key, count) for key, count in counts.items() if key[0] == size]
        selected.sort(key=lambda item: (-item[1], item[0][1:]))
        top[str(size)] = [
            {
                "skills": list(key[1:]),
                "vacancies": count,
                "hw3_salary_count": len(old_salaries[key]),
                "hw3_salary_median": median_or_none(old_salaries[key], 30),
                "salary_count": len(new_salaries[key]),
                "salary_median_30": median_or_none(new_salaries[key], 30),
                "salary_median_10": median_or_none(new_salaries[key], 10),
            }
            for key, count in selected[:10]
        ]
        by_size[str(size)] = {
            "unique": len(selected),
            "occurrences": sum(count for _, count in selected),
            "medians_30": sum(len(new_salaries[key]) >= 30 for key, _ in selected),
            "medians_10": sum(len(new_salaries[key]) >= 10 for key, _ in selected),
            "hw3_medians_30": sum(len(old_salaries[key]) >= 30 for key, _ in selected),
            "changed_medians_due_to_conversion": sum(
                median_or_none(new_salaries[key], 30)
                != median_or_none(old_salaries[key], 30)
                for key, _ in selected
            ),
        }

    summary = {
        "as_of": str(as_of),
        "source_rows": source_rows,
        "php_rows": selected_rows,
        "quality": dict(quality),
        "publication_months": dict(sorted(months.items())),
        "currencies": dict(currencies),
        "old_salary_rows": len(total_old_salaries),
        "new_salary_rows": len(total_new_salaries),
        "old_overall_median": statistics.median(total_old_salaries),
        "new_overall_median": statistics.median(total_new_salaries),
        "by_size": by_size,
        "top_10": top,
    }
    return counts, old_salaries, new_salaries, summary


def read_old_frequencies(directory, counts):
    result = {}
    for size in (1, 2, 3):
        path = directory / f"skills_{size}.csv"
        with path.open(encoding="utf-8-sig", newline="") as source:
            actual = {
                (size, *[row[f"skill{i}"] for i in range(1, size + 1)]): int(
                    row["vacancies"]
                )
                for row in csv.DictReader(source)
            }
        expected = {key: count for key, count in counts.items() if key[0] == size}
        assert actual == expected, f"Frequency mismatch with homework 3 for size {size}"
        result[str(size)] = {"compared_keys": len(actual), "differences": 0}
    return result


def load_gold(path):
    if path.suffix == ".csv":
        with path.open(encoding="utf-8-sig", newline="") as source:
            rows = list(csv.DictReader(source))
    else:
        value = json.loads(path.read_text(encoding="utf-8"))
        rows = value if isinstance(value, list) else value["rows"]
    result = {}
    for row in rows:
        skills = row["skills"]
        if isinstance(skills, str):
            skills = json.loads(skills)
        result[(int(row["stack_size"]), *skills)] = row
    assert len(result) == len(rows), "Duplicate keys in the exported gold table"
    return result


def assert_number(actual, expected, context):
    if actual in (None, "", "null") and expected is None:
        return
    assert actual not in (None, "", "null") and expected is not None, context
    assert math.isclose(
        float(actual), float(expected), rel_tol=1e-10, abs_tol=1e-8
    ), context


def verify_gold(path, threshold, counts, old_salaries, new_salaries):
    actual = load_gold(path)
    assert set(actual) == set(
        counts
    ), "The gold table has missing or extra skill stacks"
    for key, count in counts.items():
        row = actual[key]
        context = f"{path.name}: {key}"
        assert_number(row["vacancies"], count, context + " vacancies")
        assert_number(
            row["salary_count"], len(new_salaries[key]), context + " salary count"
        )
        assert_number(
            row["salary_median"],
            median_or_none(new_salaries[key], threshold),
            context + " median",
        )
        assert_number(
            row["hw3_salary_count"],
            len(old_salaries[key]),
            context + " old salary count",
        )
        assert_number(
            row["hw3_salary_median"],
            median_or_none(old_salaries[key], threshold),
            context + " old median",
        )
    return {
        "threshold": threshold,
        "compared_keys": len(actual),
        "all_metrics_match": True,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input", type=Path, default=Path.home() / "Downloads/it_vacancies_2024.csv"
    )
    parser.add_argument(
        "--as-of", type=dt.date.fromisoformat, default=dt.date(2026, 12, 10)
    )
    parser.add_argument("--reference-dir", type=Path, default=ROOT / "references")
    parser.add_argument("--gold30", type=Path)
    parser.add_argument("--gold10", type=Path)
    parser.add_argument("--output", type=Path, default=ROOT / "evidence/reference.json")
    args = parser.parse_args()
    counts, old_salaries, new_salaries, result = build_reference(args.input, args.as_of)
    result["hw3_frequency_verification"] = read_old_frequencies(
        args.reference_dir, counts
    )
    result["gold_verification"] = []
    for path, threshold in ((args.gold30, 30), (args.gold10, 10)):
        if path:
            result["gold_verification"].append(
                verify_gold(path, threshold, counts, old_salaries, new_salaries)
            )
    args.output.parent.mkdir(exist_ok=True, parents=True)
    args.output.write_text(
        json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(
        json.dumps(
            {key: value for key, value in result.items() if key != "top_10"},
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
