import argparse
import csv
import io
import json
from pathlib import Path

from prepare_data import make_client

ROOT = Path(__file__).resolve().parent


def load_counts(data):
    reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig")))
    return {(row["skill1"], row["skill2"]): int(row["vacancies"]) for row in reader}


def top_ten(counts):
    ordered = sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    return [
        {"skill1": pair[0], "skill2": pair[1], "vacancies": count}
        for pair, count in ordered[:10]
    ]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint", default="http://127.0.0.1:19010")
    parser.add_argument("--reference", type=Path, required=True)
    args = parser.parse_args()
    s3 = make_client(args.endpoint)
    response = s3.get_object(Bucket="hh-lake", Key="php/lab05/final/pairs.csv")
    data = response["Body"].read()
    response["Body"].close()
    actual = load_counts(data)
    reference = load_counts(args.reference.read_bytes())
    assert actual == reference, "Kubernetes result differs from homework 3"

    fitted = json.loads((ROOT / "results/fitted.json").read_text(encoding="utf-8"))
    assert fitted["top_10"] == top_ten(reference)
    parallel = json.loads((ROOT / "results/parallel.json").read_text(encoding="utf-8"))
    assert parallel["merged"]["top_10"] == top_ten(reference)
    assert (
        sum(worker["read_rows"] for worker in parallel["workers"])
        == fitted["read_rows"]
    )
    assert (
        sum(worker["selected_rows"] for worker in parallel["workers"])
        == fitted["selected_rows"]
    )

    (ROOT / "results/pairs.csv").write_bytes(data)
    summary = {
        "all_pairs_match": True,
        "unique_pairs": len(actual),
        "pair_occurrences": sum(actual.values()),
        "top_10_match": True,
        "top_10": top_ten(actual),
        "partitions": len(parallel["workers"]),
        "read_rows": fitted["read_rows"],
        "selected_rows": fitted["selected_rows"],
    }
    (ROOT / "results/verification.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
