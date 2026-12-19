from databricks.sdk.runtime import spark, dbutils

print("SERVERLESS JOB STARTED")

print("Current user:", spark.sql(
    "SELECT current_user()"
).first()[0])

print("Current catalog:", spark.sql(
    "SELECT current_catalog()"
).first()[0])

print("Watermark rows:", spark.table(
    "adb_de_project_dev.metadata.ingestion_watermark"
).count())

print("SERVERLESS JOB COMPLETED")