# Databricks notebook source
catalog_name = "eagleeye-uc"

spark.sql(f"CREATE SCHEMA  IF NOT EXISTS `{catalog_name}`.pharma_bronze")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS `{catalog_name}`.pharma_silver")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS `{catalog_name}`.pharma_gold")

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG `eagleeye-uc`;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS pharma_ref;

# COMMAND ----------

# MAGIC %sql
# MAGIC USE SCHEMA pharma_bronze;

# COMMAND ----------

catalog = "eagleeye-uc"
volume_path = f"/Volumes/{catalog}/pharma_bronze/raw_data"

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS iot_sensor_readings (
# MAGIC     sensor_reading_id    STRING NOT NULL,
# MAGIC     batch_id             STRING NOT NULL,
# MAGIC     device_id            STRING NOT NULL,
# MAGIC     reading_timestamp    TIMESTAMP NOT NULL,
# MAGIC     parameter_name       STRING NOT NULL,
# MAGIC     parameter_value      DECIMAL(18,6) NOT NULL,
# MAGIC     unit_of_measure      STRING NOT NULL,
# MAGIC     calibration_cert_id  STRING,
# MAGIC     ingestion_timestamp  TIMESTAMP NOT NULL
# MAGIC ) USING DELTA
# MAGIC PARTITIONED BY (batch_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS mes_batch_execution (
# MAGIC     mes_record_id        STRING NOT NULL,
# MAGIC     batch_id             STRING NOT NULL,
# MAGIC     product_code         STRING NOT NULL,
# MAGIC     product_name         STRING NOT NULL,
# MAGIC     recipe_id            STRING NOT NULL,
# MAGIC     operator_id          STRING NOT NULL,
# MAGIC     batch_start_ts       TIMESTAMP NOT NULL,
# MAGIC     batch_end_ts         TIMESTAMP NOT NULL,
# MAGIC     planned_quantity     INT NOT NULL,
# MAGIC     actual_quantity      INT NOT NULL,
# MAGIC     rejected_quantity    INT NOT NULL,
# MAGIC     facility_code        STRING NOT NULL,
# MAGIC     distribution_region  STRING NOT NULL,
# MAGIC     mes_completion_ts    TIMESTAMP NOT NULL
# MAGIC ) USING DELTA
# MAGIC PARTITIONED BY (batch_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS lims_test_results (
# MAGIC     raw_lims_id          STRING NOT NULL,
# MAGIC     batch_id             STRING NOT NULL,
# MAGIC     sample_id            STRING NOT NULL,
# MAGIC     test_name            STRING NOT NULL,
# MAGIC     raw_test_result      STRING NOT NULL,
# MAGIC     raw_result_value     STRING,
# MAGIC     spec_min             STRING,
# MAGIC     spec_max             STRING,
# MAGIC     analyst_id           STRING NOT NULL,
# MAGIC     test_method_version  STRING NOT NULL,
# MAGIC     test_completed_ts    STRING NOT NULL,
# MAGIC     raw_vial_count       STRING NOT NULL,
# MAGIC     source_system        STRING NOT NULL DEFAULT 'LIMS',
# MAGIC     ingestion_timestamp  TIMESTAMP NOT NULL
# MAGIC ) USING DELTA
# MAGIC PARTITIONED BY (batch_id)
# MAGIC TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported');

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS erp_inventory_feed (
# MAGIC     erp_raw_id           STRING NOT NULL,
# MAGIC     batch_id             STRING NOT NULL,
# MAGIC     raw_vial_count       STRING NOT NULL,
# MAGIC     raw_yield_pct        STRING,
# MAGIC     planned_quantity     STRING NOT NULL,
# MAGIC     source_system        STRING NOT NULL DEFAULT 'SAP_ERP',
# MAGIC     ingestion_timestamp  TIMESTAMP NOT NULL
# MAGIC ) USING DELTA
# MAGIC PARTITIONED BY (batch_id)
# MAGIC TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported');

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS rejected_lot_detail (
# MAGIC     reject_record_id     STRING NOT NULL,
# MAGIC     batch_id             STRING NOT NULL,
# MAGIC     reject_category      STRING NOT NULL,
# MAGIC     secondary_reject_count INT NOT NULL,
# MAGIC     rejection_timestamp  TIMESTAMP NOT NULL,
# MAGIC     inspector_id         STRING NOT NULL,
# MAGIC     ingestion_timestamp  TIMESTAMP NOT NULL
# MAGIC ) USING DELTA
# MAGIC PARTITIONED BY (batch_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS qa_approval_events (
# MAGIC     qa_event_id          STRING NOT NULL,
# MAGIC     batch_id             STRING NOT NULL,
# MAGIC     event_type           STRING NOT NULL,
# MAGIC     approver_id          STRING NOT NULL,
# MAGIC     approval_timestamp   STRING NOT NULL,
# MAGIC     esignature_hash      STRING NOT NULL,
# MAGIC     source_system        STRING NOT NULL DEFAULT 'QA_SYSTEM',
# MAGIC     ingestion_timestamp  TIMESTAMP NOT NULL
# MAGIC ) USING DELTA
# MAGIC PARTITIONED BY (batch_id)
# MAGIC TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported');

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS `eagleeye-uc`.pharma_ref.batch_yield_baselines (
# MAGIC     product_code         STRING NOT NULL,
# MAGIC     mean_yield_pct       DECIMAL(8,4) NOT NULL,
# MAGIC     stddev_yield_pct     DECIMAL(8,4) NOT NULL,
# MAGIC     ucl_yield_pct        DECIMAL(8,4) NOT NULL,
# MAGIC     lcl_yield_pct        DECIMAL(8,4) NOT NULL,
# MAGIC     sample_count         INT NOT NULL,
# MAGIC     baseline_period_end  DATE NOT NULL
# MAGIC ) USING DELTA;

# COMMAND ----------

catalog = "eagleeye-uc"

def load_bronze_table(file_pattern, table_name, checkpoint_folder):
    return (spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        
        .option("cloudFiles.schemaLocation", f"/Volumes/{catalog}/pharma_bronze/checkpoints/{table_name}_schema_logs")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"/Volumes/{catalog}/pharma_bronze/raw_data/{file_pattern}")
        .writeStream
        .format("delta")
        .option("checkpointLocation", f"/Volumes/{catalog}/pharma_bronze/checkpoints/{checkpoint_folder}")
        .option("mergeSchema", "true") 
        .trigger(availableNow=True)
        .table(f"`{catalog}`.pharma_bronze.{table_name}"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'mes_batch_execution' AS tbl, COUNT(*) AS cnt FROM mes_batch_execution
# MAGIC UNION ALL SELECT 'iot_sensor_readings', COUNT(*) FROM iot_sensor_readings
# MAGIC UNION ALL SELECT 'lims_test_results', COUNT(*) FROM lims_test_results
# MAGIC UNION ALL SELECT 'rejected_lot_detail', COUNT(*) FROM rejected_lot_detail
# MAGIC UNION ALL SELECT 'qa_approval_events', COUNT(*) FROM qa_approval_events
# MAGIC UNION ALL SELECT 'erp_inventory_feed', COUNT(*) FROM erp_inventory_feed
# MAGIC ORDER BY tbl;

# COMMAND ----------

load_bronze_table("mes_batches_*.csv", "mes_batch_execution", "mes_checkpoint")
load_bronze_table("iot_readings_*.csv", "iot_sensor_readings", "iot_checkpoint")
load_bronze_table("lims_results_*.csv", "lims_test_results", "lims_checkpoint")
load_bronze_table("erp_feed_*.csv", "erp_inventory_feed", "erp_checkpoint")
load_bronze_table("rejected_lots_*.csv", "rejected_lot_detail", "rej_checkpoint")
load_bronze_table("qa_approvals_*.csv", "qa_approval_events", "qa_checkpoint")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'mes' as tbl, count(*) as cnt FROM `eagleeye-uc`.pharma_bronze.mes_batch_execution
# MAGIC UNION ALL SELECT 'iot', count(*) FROM `eagleeye-uc`.pharma_bronze.iot_sensor_readings
# MAGIC UNION ALL SELECT 'lims', count(*) FROM `eagleeye-uc`.pharma_bronze.lims_test_results
# MAGIC UNION ALL SELECT 'erp', count(*) FROM `eagleeye-uc`.pharma_bronze.erp_inventory_feed
# MAGIC UNION ALL SELECT 'rejected', count(*) FROM `eagleeye-uc`.pharma_bronze.rejected_lot_detail
# MAGIC UNION ALL SELECT 'qa', count(*) FROM `eagleeye-uc`.pharma_bronze.qa_approval_events;

# COMMAND ----------

# MAGIC %sql
# MAGIC /*
# MAGIC DROP TABLE IF EXISTS `eagleeye-uc`.pharma_bronze.mes_batch_execution;
# MAGIC DROP TABLE IF EXISTS `eagleeye-uc`.pharma_bronze.iot_sensor_readings;
# MAGIC DROP TABLE IF EXISTS `eagleeye-uc`.pharma_bronze.lims_test_results;
# MAGIC DROP TABLE IF EXISTS `eagleeye-uc`.pharma_bronze.erp_inventory_feed;
# MAGIC DROP TABLE IF EXISTS `eagleeye-uc`.pharma_bronze.rejected_lot_detail;
# MAGIC DROP TABLE IF EXISTS `eagleeye-uc`.pharma_bronze.qa_approval_events;
# MAGIC */

# COMMAND ----------

#dbutils.fs.rm(f"/Volumes/{catalog}/pharma_bronze/checkpoints", True)

# COMMAND ----------

load_bronze_table("rejected_lots_*.csv", "rejected_lot_detail", "rej_checkpoint")

# COMMAND ----------

load_bronze_table("mes_batches_*.csv", "mes_batch_execution", "mes_checkpoint")

# COMMAND ----------

load_bronze_table("iot_readings_*.csv", "iot_sensor_readings", "iot_checkpoint")

# COMMAND ----------

load_bronze_table("lims_results_*.csv", "lims_test_results", "lims_checkpoint")

# COMMAND ----------

load_bronze_table("erp_feed_*.csv", "erp_inventory_feed", "erp_checkpoint")

# COMMAND ----------

load_bronze_table("rejected_lots_*.csv", "rejected_lot_detail", "rej_checkpoint")

# COMMAND ----------

load_bronze_table("qa_approvals_*.csv", "qa_approval_events", "qa_checkpoint")