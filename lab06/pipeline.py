"""Three Iceberg layers, real Spark calculations and two gold snapshots."""

import argparse
import csv
import gc
import itertools
import json
import os
import time
from datetime import date
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.csv as pacsv
from botocore.config import Config
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.transforms import MonthTransform
from pyspark.sql import SparkSession, functions as F, types as T


ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
EVIDENCE = ROOT / "evidence"
PATTERN = r"(^|[^a-zа-яё0-9])php([0-9]+(\.[0-9]+)*)?([^a-zа-яё0-9]|$)"


def save(name, value):
    destination = ROOT / name
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(
        json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )
    console_value = json.dumps(value, ensure_ascii=False, default=str)
    if len(console_value) > 12000:
        print(
            name,
            f"saved {len(value)} entries, full result in the JSON file",
            flush=True,
        )
    else:
        print(name, console_value, flush=True)


def catalog_for(args):
    (ROOT / "catalog").mkdir(exist_ok=True)
    props = {
        "uri": f"sqlite:///{ROOT / 'catalog/lakehouse.db'}",
        "warehouse": args.warehouse,
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
    }
    if args.warehouse.startswith("s3://"):
        props.update(
            {
                "s3.endpoint": args.endpoint,
                "s3.access-key-id": os.environ["RUSTFS_ACCESS_KEY"],
                "s3.secret-access-key": os.environ["RUSTFS_SECRET_KEY"],
                "s3.region": "us-east-1",
                "s3.force-virtual-addressing": "false",
            }
        )
        bucket = args.warehouse.split("/")[2]
        s3 = s3_client(args.endpoint)
        if bucket not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
            s3.create_bucket(Bucket=bucket)
    return SqlCatalog("vkedu", **props)


def s3_client(endpoint):
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.environ["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=os.environ["RUSTFS_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def bronze_layer(catalog, source):
    namespace = "bronze"
    catalog.create_namespace_if_not_exists(namespace)
    if catalog.table_exists((namespace, "vacancies")):
        table = catalog.load_table((namespace, "vacancies"))
        print(
            "Reusing existing bronze snapshot",
            table.current_snapshot().snapshot_id,
            flush=True,
        )
        return table
    with source.open(encoding="utf-8-sig", newline="") as handle:
        fields = next(csv.reader(handle))
    schema = pa.schema([pa.field(name, pa.string()) for name in fields])
    table = catalog.create_table((namespace, "vacancies"), schema=schema)
    reader = pacsv.open_csv(
        source,
        read_options=pacsv.ReadOptions(block_size=8 * 1024 * 1024),
        parse_options=pacsv.ParseOptions(newlines_in_values=True),
        convert_options=pacsv.ConvertOptions(
            column_types={name: pa.string() for name in fields},
            strings_can_be_null=False,
        ),
    )
    batches = []
    size = total = 0
    for batch in reader:
        batches.append(batch)
        size += batch.nbytes
        total += batch.num_rows
        if size >= 48 * 1024 * 1024:
            table.append(pa.Table.from_batches(batches, schema=schema))
            batches = []
            size = 0
    if batches:
        table.append(pa.Table.from_batches(batches, schema=schema))
    save(
        "evidence/bronze.json",
        {
            "rows": total,
            "columns": fields,
            "all_columns_string": True,
            "schema": str(table.schema()),
            "snapshot_id": table.current_snapshot().snapshot_id,
            "location": table.location(),
            "input_bytes": source.stat().st_size,
        },
    )
    return table


def silver_layer(spark, catalog, bronze, as_of):
    fields = [
        "vacancy_id",
        "employer_id",
        "employer_name",
        "name",
        "role",
        "area",
        "published_at",
        "snapshot_date",
        "salary_from",
        "salary_to",
        "currency",
        "gross",
        "key_skills",
    ]
    arrow = bronze.scan(selected_fields=tuple(fields)).to_arrow()
    frame = spark.createDataFrame(
        arrow.to_pylist(),
        T.StructType([T.StructField(n, T.StringType()) for n in fields]),
    )
    del arrow
    gc.collect()
    segment = frame.filter(
        (F.col("role") == "Программист, разработчик") & F.lower("name").rlike(PATTERN)
    )
    # Skills use the same literal-space trim, case folding and deduplication as HW3.
    clean_skills = F.expr(
        "array_sort(array_distinct(filter(transform(split(coalesce(key_skills, ''), ';'), "
        "x -> lower(trim(x))), x -> x <> '')))"
    )
    typed = segment.select(
        F.col("vacancy_id").cast("long").alias("vacancy_id"),
        F.col("employer_id").cast("long").alias("employer_id"),
        "employer_name",
        "name",
        "role",
        "area",
        F.to_date("published_at", "yyyy-MM-dd").alias("published_date"),
        F.to_date("snapshot_date", "yyyy-MM-dd").alias("snapshot_date"),
        F.col("salary_from").cast("double").alias("salary_from"),
        F.col("salary_to").cast("double").alias("salary_to"),
        F.upper("currency").alias("currency"),
        F.lower("gross").alias("gross_text"),
        clean_skills.alias("skills"),
    )
    lo, hi = F.col("salary_from"), F.col("salary_to")
    valid_bound = lambda value: value.isNull() | (
        (value > 0) & (~F.isnan(value)) & (value < F.lit(float("inf")))
    )
    bounds_ok = (
        valid_bound(lo) & valid_bound(hi) & (lo.isNull() | hi.isNull() | (lo <= hi))
    )
    midpoint = F.when(lo.isNotNull() & hi.isNotNull(), (lo + hi) / 2).otherwise(
        F.coalesce(lo, hi)
    )
    rubric = F.col("currency").isin("RUB", "RUR")
    gross_ok = F.col("gross_text").isin("true", "false")
    converted = midpoint * F.when(F.col("gross_text") == "true", F.lit(0.87)).otherwise(
        F.lit(1.0)
    )

    # Missing identifiers/names break traceability, so flag such records explicitly.
    required_ok = (
        F.col("vacancy_id").isNotNull()
        & (F.length(F.trim("name")) > 0)
        & (F.length("role") > 0)
    )
    # A missing/unparseable/future publication date cannot form a reliable month partition.
    published_ok = F.col("published_date").isNotNull() & (
        F.col("published_date") <= F.lit(as_of)
    )
    # Negative, nonfinite or reversed salary bounds are corrupt, not zero salaries.
    # Currency must be rubles because no exchange-rate dataset is supplied.
    # Unknown gross status cannot be converted to net without inventing assumptions.
    # Extreme net salaries are flagged and removed from salary statistics only.
    range_ok = converted.between(10_000.0, 2_000_000.0)
    salary_candidate = bounds_ok & rubric & gross_ok & midpoint.isNotNull()
    # Empty/duplicated skills would inflate counts; the cleaned array must be canonical.
    skills_ok = (F.size("skills") == F.size(F.array_distinct("skills"))) & (
        ~F.exists("skills", lambda x: x.isNull() | (x == ""))
    )
    checks = {
        "required_fields": required_ok,
        "publication_date": published_ok,
        "salary_bounds": bounds_ok,
        "ruble_currency": rubric,
        "gross_flag": gross_ok,
        "net_salary_range": (~salary_candidate) | range_ok,
        "canonical_skills": skills_ok,
    }
    quality_columns = [
        F.coalesce(expression, F.lit(False)).alias("ok_" + name)
        for name, expression in checks.items()
    ]
    silver = (
        typed.select("*", *quality_columns)
        .withColumn(
            "salary_net", F.when(bounds_ok & rubric & gross_ok & range_ok, converted)
        )
        .withColumn(
            "salary_hw3",
            F.when(bounds_ok & rubric & (F.col("gross_text") == "false"), midpoint),
        )
        .withColumn("is_gross", F.col("gross_text").cast("boolean"))
        .drop("gross_text")
    )
    silver = silver.withColumn(
        "published_date", F.when(F.col("ok_publication_date"), F.col("published_date"))
    ).cache()
    count = silver.count()
    quality = (
        silver.agg(
            *[
                F.sum(F.when(~F.col("ok_" + name), 1).otherwise(0)).alias(name)
                for name in checks
            ]
        )
        .first()
        .asDict()
    )
    quality.update(
        silver.agg(
            F.count("salary_net").alias("net_salary_rows"),
            F.count("salary_hw3").alias("hw3_salary_rows"),
            F.sum(
                F.when(
                    F.col("is_gross") & F.col("salary_net").isNotNull(), 1
                ).otherwise(0)
            ).alias("converted_gross_rows"),
        )
        .first()
        .asDict()
    )
    save(
        "evidence/quality.json",
        {
            "rows": count,
            "as_of": str(as_of),
            "failed_checks": quality,
            "policy": "Keep variant vacancies and flags; unsupported or invalid salary becomes null, not zero. Invalid publication date becomes null.",
            "tax_assumption": "For this 2024 dataset gross ruble offers are multiplied by 0.87. This is a comparable monthly offer estimate, not individual annual tax calculation.",
        },
    )
    catalog.create_namespace_if_not_exists("silver")
    data = spark_to_arrow(silver)
    if catalog.table_exists(("silver", "php_vacancies")):
        table = catalog.load_table(("silver", "php_vacancies"))
        table.overwrite(data)
    else:
        table = catalog.create_table(("silver", "php_vacancies"), schema=data.schema)
        field_id = table.schema().find_field("published_date").field_id
        with table.update_spec() as update:
            update.add_field("published_date", MonthTransform(), "publication_month")
        table.append(data)
    partitions = table.inspect.partitions().to_pylist()
    save(
        "evidence/silver.json",
        {
            "rows": count,
            "schema": str(table.schema()),
            "partition_spec": str(table.spec()),
            "partitions": partitions,
            "snapshot_id": table.current_snapshot().snapshot_id,
            "location": table.location(),
        },
    )
    return silver, table


def spark_to_arrow(frame):
    fields = []
    for field in frame.schema.fields:
        kind = field.dataType
        if isinstance(kind, T.StringType):
            arrow_type = pa.string()
        elif isinstance(kind, (T.LongType, T.IntegerType)):
            arrow_type = pa.int64()
        elif isinstance(kind, T.DoubleType):
            arrow_type = pa.float64()
        elif isinstance(kind, T.DateType):
            arrow_type = pa.date32()
        elif isinstance(kind, T.BooleanType):
            arrow_type = pa.bool_()
        elif isinstance(kind, T.ArrayType) and isinstance(
            kind.elementType, T.StringType
        ):
            arrow_type = pa.list_(pa.string())
        else:
            raise TypeError(f"Unsupported result column {field}")
        fields.append(pa.field(field.name, arrow_type))
    return pa.Table.from_pylist(
        [r.asDict(recursive=True) for r in frame.collect()], schema=pa.schema(fields)
    )


def export_gold(table, path):
    names = table.column_names
    with path.open("w", encoding="utf-8-sig", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=names)
        writer.writeheader()
        for row in table.to_pylist():
            row["skills"] = json.dumps(row["skills"], ensure_ascii=False)
            writer.writerow(row)


def gold_layer(spark, catalog, silver):
    # Generate ordered combinations in Spark SQL, not on the driver.
    # Index ordering i<j<k guarantees distinct skills and one occurrence per vacancy.
    silver.createOrReplaceTempView("clean_vacancies")
    stacks = spark.sql(
        """
        SELECT array(skill) AS skills, salary_net, salary_hw3
        FROM clean_vacancies LATERAL VIEW explode(skills) AS skill
        UNION ALL
        SELECT array(skills[i], skills[j]) AS skills, salary_net, salary_hw3
        FROM clean_vacancies
        LATERAL VIEW posexplode(skills) AS i, first_skill
        LATERAL VIEW posexplode(skills) AS j, second_skill
        WHERE i < j
        UNION ALL
        SELECT array(skills[i], skills[j], skills[k]) AS skills, salary_net, salary_hw3
        FROM clean_vacancies
        LATERAL VIEW posexplode(skills) AS i, first_skill
        LATERAL VIEW posexplode(skills) AS j, second_skill
        LATERAL VIEW posexplode(skills) AS k, third_skill
        WHERE i < j AND j < k
    """
    )
    aggregates = (
        stacks.groupBy("skills")
        .agg(
            F.count(F.lit(1)).alias("vacancies"),
            F.count("salary_net").alias("salary_count"),
            F.median("salary_net").alias("raw_median"),
            F.count("salary_hw3").alias("hw3_salary_count"),
            F.median("salary_hw3").alias("raw_hw3_median"),
        )
        .withColumn("stack_size", F.size("skills"))
        .cache()
    )
    aggregates.count()
    catalog.create_namespace_if_not_exists("gold")
    gold = None
    snapshots = []
    for support in (30, 10):
        result = aggregates.select(
            "stack_size",
            "skills",
            "vacancies",
            "salary_count",
            F.when(F.col("salary_count") >= support, F.col("raw_median")).alias(
                "salary_median"
            ),
            "hw3_salary_count",
            F.when(F.col("hw3_salary_count") >= support, F.col("raw_hw3_median")).alias(
                "hw3_salary_median"
            ),
            F.lit(support).alias("min_salary_count"),
        ).orderBy("stack_size", "skills")
        arrow = spark_to_arrow(result)
        if gold is None:
            if catalog.table_exists(("gold", "skill_salaries")):
                raise RuntimeError(
                    "Gold already exists. Use a fresh catalog/warehouse for a new experiment."
                )
            gold = catalog.create_table(("gold", "skill_salaries"), schema=arrow.schema)
            gold.append(arrow)
            gold.manage_snapshots().create_tag(
                gold.current_snapshot().snapshot_id, "hw3"
            ).commit()
        else:
            gold.overwrite(arrow)
        snapshot = gold.current_snapshot()
        snapshots.append({"support": support, "snapshot_id": snapshot.snapshot_id})
        export_gold(gold.scan().to_arrow(), RESULTS / f"gold{support}.csv")
        top = {}
        for size in (1, 2, 3):
            top[str(size)] = [
                r.asDict(recursive=True)
                for r in result.filter(F.col("stack_size") == size)
                .orderBy(F.desc("vacancies"), F.asc("skills"))
                .limit(10)
                .collect()
            ]
        save(f"results/top10-{support}.json", top)
    old_snapshot = gold.snapshot_by_name("hw3")
    old = gold.scan(snapshot_id=old_snapshot.snapshot_id).to_arrow()
    current = gold.scan().to_arrow()
    old_rows = {tuple(r["skills"]): r for r in old.to_pylist()}
    new_rows = {tuple(r["skills"]): r for r in current.to_pylist()}
    changed = []
    for key, row in new_rows.items():
        before = old_rows[key]
        if before["salary_median"] != row["salary_median"]:
            changed.append(
                {
                    "skills": list(key),
                    "salary_count": row["salary_count"],
                    "before": before["salary_median"],
                    "after": row["salary_median"],
                }
            )
        assert before["vacancies"] == row["vacancies"]
        if before["salary_median"] is not None:
            assert before["salary_median"] == row["salary_median"]
    save(
        "evidence/snapshots.json",
        {
            "snapshots": gold.inspect.snapshots().to_pylist(),
            "history": gold.inspect.history().to_pylist(),
            "refs": gold.inspect.refs().to_pylist(),
            "hw3_snapshot": old_snapshot.snapshot_id,
            "current_snapshot": gold.current_snapshot().snapshot_id,
            "rows_hw3": old.num_rows,
            "rows_current": current.num_rows,
            "changed_medians": len(changed),
            "examples": changed[:15],
            "previous_values_preserved": True,
        },
    )
    save("results/version-differences.json", changed)
    aggregates.unpersist()
    return gold


def compare_hw3():
    result = {}
    with (RESULTS / "gold30.csv").open(encoding="utf-8-sig", newline="") as source:
        gold = list(csv.DictReader(source))
    for size in (1, 2, 3):
        reference = ROOT / f"references/skills_{size}.csv"
        with reference.open(encoding="utf-8-sig", newline="") as source:
            expected = {
                tuple(r[f"skill{i}"] for i in range(1, size + 1)): int(r["vacancies"])
                for r in csv.DictReader(source)
            }
        actual = {
            tuple(json.loads(r["skills"])): int(r["vacancies"])
            for r in gold
            if int(r["stack_size"]) == size
        }
        assert actual == expected, f"HW3 frequency difference for size {size}"
        result[str(size)] = {
            "unique": len(actual),
            "occurrences": sum(actual.values()),
            "differences": 0,
        }
    save("evidence/hw3-frequency-comparison.json", result)


def storage_evidence(args, catalog):
    if not args.warehouse.startswith("s3://"):
        return
    bucket = args.warehouse.split("/")[2]
    s3 = s3_client(args.endpoint)
    objects = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
        objects.extend(
            {"key": x["Key"], "bytes": x["Size"]} for x in page.get("Contents", [])
        )
    save(
        "evidence/s3-objects.json",
        {
            "bucket": bucket,
            "objects": objects,
            "object_count": len(objects),
            "bytes": sum(x["bytes"] for x in objects),
        },
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input", type=Path, default=Path("/input/it_vacancies_2024.csv")
    )
    parser.add_argument("--warehouse", default="s3://vkedu-lab06/warehouse")
    parser.add_argument("--endpoint", default="http://host.docker.internal:19000")
    parser.add_argument("--as-of", type=date.fromisoformat, default=date(2026, 12, 10))
    args = parser.parse_args()
    RESULTS.mkdir(exist_ok=True)
    EVIDENCE.mkdir(exist_ok=True)
    started = time.monotonic()
    catalog = catalog_for(args)
    bronze = bronze_layer(catalog, args.input)
    spark = (
        SparkSession.builder.appName("VK Education HW6 PHP Lakehouse")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        silver, _ = silver_layer(spark, catalog, bronze, args.as_of)
        gold_layer(spark, catalog, silver)
        compare_hw3()
        storage_evidence(args, catalog)
        save(
            "evidence/run-summary.json",
            {
                "completed": True,
                "seconds": round(time.monotonic() - started, 3),
                "spark_version": spark.version,
                "spark_master": spark.sparkContext.master,
                "warehouse": args.warehouse,
                "as_of": str(args.as_of),
            },
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
