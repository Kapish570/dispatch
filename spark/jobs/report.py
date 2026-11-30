"""Пакетний звіт C30 (DPC О4.2, О4.4): заявки й час виконання за районами.

Основа — заготовка каркаса DPC (spark/jobs/report.py). Запускає api через spark-runner:
    POST http://spark-runner:8000/jobs
    {"script": "report.py", "args": ["--facts", "/data/history", "--dim", "/data/districts",
                                     "--out", "/data/reports/runs/{run}"]}
З'єднання історії з довідником районів і групування — DataFrame API, без collect() у драйвері.
Середнє = загальна сума хвилин / кількість (не середнє частинних середніх). Суми й лічильники — цілі.
О4.4: --broadcast off вимикає з'єднання з розсиланням довідника (тоді з'єднання з перетасуванням і видно
перекіс гарячого ключа), --aqe on|off — адаптивне виконання з поділом перекошених частин з'єднання,
--salt N — соління гарячого ключа (рядок довідника дублюється для кожної солі).
"""

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def session(aqe: bool, broadcast: bool) -> SparkSession:
    return (
        SparkSession.builder.appName("report")
        .config("spark.sql.adaptive.enabled", aqe)
        .config("spark.sql.adaptive.skewJoin.enabled", aqe)
        .config("spark.sql.autoBroadcastJoinThreshold", "10m" if broadcast else "-1")
        .getOrCreate()
    )


def build(facts: DataFrame, dim: DataFrame, salt: int = 0) -> DataFrame:
    if salt:
        # Соління: кожен рядок фактів отримує сіль 0..salt-1, рядок довідника дублюється для всіх солей.
        facts = facts.withColumn("salt", F.abs(F.xxhash64("request_id")) % salt)
        dim = dim.crossJoin(F.broadcast(dim.sparkSession.range(salt).withColumnRenamed("id", "salt")))
        joined = facts.join(dim, ["district", "salt"])
    else:
        joined = facts.join(dim, "district")
    return (
        joined.groupBy("district", "name")
        .agg(F.count(F.lit(1)).alias("requests"), F.sum("minutes").cast("long").alias("total_minutes"))
        .withColumn("avg_minutes", F.col("total_minutes") / F.col("requests"))
        .orderBy("district")
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--facts", required=True)
    parser.add_argument("--dim", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--partitions", type=int, default=0)
    parser.add_argument("--aqe", choices=["on", "off"], default="on")
    parser.add_argument("--broadcast", choices=["on", "off"], default="on")
    parser.add_argument("--salt", type=int, default=0)
    args = parser.parse_args()

    spark = session(args.aqe == "on", args.broadcast == "on")
    if args.partitions:
        spark.conf.set("spark.sql.shuffle.partitions", args.partitions)

    report = build(spark.read.parquet(args.facts), spark.read.parquet(args.dim), args.salt)
    report.write.mode("error").parquet(args.out)

    out = Path(args.out)
    (out / "_plan.txt").write_text(report._jdf.queryExecution().executedPlan().toString(), encoding="utf-8")
    print(f"report written to {out}")
    spark.stop()


if __name__ == "__main__":
    main()
