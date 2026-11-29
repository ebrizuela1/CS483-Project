from __future__ import annotations


def session(cfg):
    from pyspark.sql import SparkSession
    # Reuse a Databricks notebook's active classic session without overriding its master.
    active = SparkSession.getActiveSession()
    if active is None:
        builder = SparkSession.builder.appName("TradingCS483")
        if cfg.get("spark_master"):
            builder = builder.master(cfg["spark_master"])
        active = builder.getOrCreate()
    active.conf.set("spark.sql.session.timeZone", "UTC")
    active.conf.set("spark.sql.shuffle.partitions", str(cfg["shuffle_partitions"]))
    return active


def calendar_frame(spark, start, end):
    import exchange_calendars as ec
    import pandas as pd
    cal = ec.get_calendar("XNYS", start=start, end=str((pd.Timestamp(end) + pd.Timedelta(days=14)).date()))
    schedule = cal.schedule
    rows = []
    for idx, (day, row) in enumerate(schedule.iterrows()):
        nxt = schedule.index[idx + 1].date() if idx + 1 < len(schedule) else None
        rows.append((day.date(), idx, row["open"].to_pydatetime(), row["close"].to_pydatetime(),
                     int((row["close"] - row["open"]).total_seconds() / 60), nxt))
    return spark.createDataFrame(rows,
        "date date, session_idx long, session_open timestamp, session_close timestamp, "
        "expected_minutes long, next_date date")
