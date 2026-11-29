# Databricks notebook source
DB = "workspace.profitable"
VOLUME = "raw"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DB}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {DB}.{VOLUME}")

# COMMAND ----------

spark.sql(f"SHOW VOLUMES IN {DB}").show()
spark.range(5).show()
