"""Потокова задача C30 (DPC ЛР5): кількість заявок у роботі за районом на кінець кожного 15-хвилинного інтервалу.

Основа — заготовка каркаса DPC (spark/jobs/stream.py): джерело Kafka, схема JSON, контрольна точка, foreachBatch.
Джерело — тема team-status (події сайту/гарячої лінії та контрольні набори генератора).

  * Час події — event_time (UTC, ISO 8601 з Z); вікна [початок, кінець): подія точно на межі — у наступному.
  * Дублі (О5.1): dropDuplicatesWithinWatermark за event_id — стан дедуплікації обмежений межею часу подій.
  * Агрегування (О5.2): вікно 15 хв, зміна «в роботі» за вікно: accepted = +1, done = −1. Стан на межу —
    накопичена сума фіналізованих вікон (panel_delta + віконна сума в SQL), тому новий інтервал не
    обнуляє стан, а заявка, прийнята раніше, лишається в роботі до done.
  * Фіналізація: режим append — вікно видається один раз, коли межа часу подій (максимальний час події
    мінус WATERMARK_MINUTES) пройшла його кінець. Останні вікна скінченного набору фіналізує подія tick.
  * Відновлення (О5.4): контрольна точка в /data/checkpoints/stream; запис — upsert за (district, window_end),
    тож повторне виконання мікропакета після перезапуску не створює другого запису й не додає зміну двічі.
STREAM_SOURCE=files — читання JSONL з каталогу (локальна перевірка без Kafka; у compose не використовується).
"""

import os

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

CHECKPOINT = os.environ.get("CHECKPOINT", "/data/checkpoints/stream")
WATERMARK = f"{os.environ.get('WATERMARK_MINUTES', '10')} minutes"
WINDOW = "15 minutes"

SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("request_id", StringType()),
        StructField("team_id", StringType()),
        StructField("district", StringType()),
        StructField("status", StringType()),
        StructField("event_time", StringType()),
    ]
)


def write_batch(batch: DataFrame, batch_id: int) -> None:
    """Ідемпотентний приймач: upsert фіналізованих вікон в одній транзакції. Повторна доставка того
    самого мікропакета (після відмови) перезаписує ті самі рядки тими самими значеннями."""
    rows = [r.asDict() for r in batch.collect()]  # фіналізовані вікна — кілька рядків на мікропакет
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn, conn.transaction():
        for r in rows:
            conn.execute(
                """INSERT INTO panel_delta (district, window_end, delta, events, batch_id)
                       VALUES (%(district)s, %(window_end)s, %(delta)s, %(events)s, %(batch_id)s)
                       ON CONFLICT (district, window_end)
                       DO UPDATE SET delta = EXCLUDED.delta, events = EXCLUDED.events, batch_id = EXCLUDED.batch_id""",
                {**r, "batch_id": batch_id},
            )
    print(f"batch {batch_id}: {len(rows)} finalized windows", flush=True)


def source(spark: SparkSession) -> DataFrame:
    if os.environ.get("STREAM_SOURCE", "kafka") == "files":
        raw = spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).json(os.environ["STREAM_DIR"])
        return raw
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", os.environ.get("STATUS_TOPIC", "team-status"))
        .option("startingOffsets", "earliest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
        .select("e.*")
    )


def build(events: DataFrame) -> DataFrame:
    return (
        events.withColumn("event_time", F.to_timestamp("event_time"))
        .withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark(["event_id"])
        .where(F.col("status").isin("accepted", "done"))  # tick лише просуває межу часу подій
        .withColumn("delta", F.when(F.col("status") == "accepted", 1).otherwise(-1))
        .groupBy(F.window("event_time", WINDOW), "district")
        .agg(F.sum("delta").cast("int").alias("delta"), F.count(F.lit(1)).cast("int").alias("events"))
        .select("district", F.col("window.end").alias("window_end"), "delta", "events")
    )


def main() -> None:
    spark = SparkSession.builder.appName("stream").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    query = (
        build(source(spark))
        .writeStream.outputMode("append")
        .option("checkpointLocation", CHECKPOINT)
        .foreachBatch(write_batch)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
