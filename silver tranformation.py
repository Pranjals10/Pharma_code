# Databricks notebook source
# MAGIC %sql
# MAGIC USE CATALOG `eagleeye-uc`;
# MAGIC USE SCHEMA pharma_silver;

# COMMAND ----------

#catalog = "eagleeye-uc"
# Wipe the Silver checkpoints
#dbutils.fs.rm(f"/Volumes/{catalog}/pharma_silver/checkpoints", True)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS `eagleeye-uc`.pharma_silver.checkpoints;

# COMMAND ----------

catalog = "eagleeye-uc"

def process_lims(df_micro_batch, batch_num):
    
    df_deduped = df_micro_batch.dropDuplicates(["raw_lims_id"])
    
    
    df_deduped.createOrReplaceTempView("lims_updates")
    
    
    spark.sql(f"""
        MERGE INTO `{catalog}`.pharma_silver.lims_quality_results t
        USING (
            SELECT
                raw_lims_id AS lims_result_id,
                batch_id,
                sample_id,
                test_name,
                raw_test_result AS test_result,
                TRY_CAST(raw_result_value AS DECIMAL(18,6)) AS result_value,
                TRY_CAST(spec_min AS DECIMAL(18,6)) AS specification_min,
                TRY_CAST(spec_max AS DECIMAL(18,6)) AS specification_max,
                analyst_id,
                test_method_version,
                TRY_CAST(test_completed_ts AS TIMESTAMP) AS test_completed_ts,
                TRY_CAST(raw_vial_count AS INT) AS lims_vial_count
            FROM lims_updates
        ) s
        ON t.lims_result_id = s.lims_result_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


(spark.readStream
 .option("ignoreDeletes", "true") 
 .table(f"`{catalog}`.pharma_bronze.lims_test_results")
 .writeStream
 .trigger(availableNow=True)
 .option("checkpointLocation", f"/Volumes/{catalog}/pharma_silver/checkpoints/lims_chk")
 .foreachBatch(process_lims)
 .start())

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS lims_quality_results (
# MAGIC     lims_result_id       STRING NOT NULL,
# MAGIC     batch_id             STRING NOT NULL,
# MAGIC     sample_id            STRING NOT NULL,
# MAGIC     test_name            STRING NOT NULL,
# MAGIC     test_result          STRING NOT NULL,
# MAGIC     result_value         DECIMAL(18,6),
# MAGIC     specification_min    DECIMAL(18,6),
# MAGIC     specification_max    DECIMAL(18,6),
# MAGIC     analyst_id           STRING NOT NULL,
# MAGIC     test_method_version  STRING NOT NULL,
# MAGIC     test_completed_ts    TIMESTAMP NOT NULL,
# MAGIC     lims_vial_count      INT NOT NULL
# MAGIC ) USING DELTA
# MAGIC PARTITIONED BY (batch_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS erp_batch_inventory (
# MAGIC     erp_inventory_id        STRING NOT NULL,
# MAGIC     batch_id                STRING NOT NULL,
# MAGIC     erp_vial_count          INT NOT NULL,
# MAGIC     erp_yield_pct           DECIMAL(8,4) NOT NULL,
# MAGIC     planned_quantity        INT NOT NULL,
# MAGIC     rejected_included       BOOLEAN NOT NULL,
# MAGIC     transformation_version  STRING NOT NULL,
# MAGIC     transformed_by          STRING NOT NULL,
# MAGIC     transformation_ts       TIMESTAMP NOT NULL,
# MAGIC     erp_load_ts             TIMESTAMP NOT NULL
# MAGIC ) USING DELTA
# MAGIC PARTITIONED BY (batch_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS iot_batch_parameters (
# MAGIC     batch_id             STRING NOT NULL,
# MAGIC     avg_temperature      DECIMAL(18,6),
# MAGIC     avg_pressure         DECIMAL(18,6),
# MAGIC     avg_ph               DECIMAL(18,6),
# MAGIC     avg_flow_rate        DECIMAL(18,6),
# MAGIC     min_temperature      DECIMAL(18,6),
# MAGIC     max_temperature      DECIMAL(18,6),
# MAGIC     reading_count        INT NOT NULL,
# MAGIC     all_calibrated       BOOLEAN NOT NULL,
# MAGIC     parameter_summary_ts TIMESTAMP NOT NULL
# MAGIC ) USING DELTA
# MAGIC PARTITIONED BY (batch_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS qa_batch_approvals (
# MAGIC     batch_id             STRING NOT NULL,
# MAGIC     qa_approver_id       STRING NOT NULL,
# MAGIC     qa_approval_ts       TIMESTAMP NOT NULL,
# MAGIC     esignature_hash      STRING NOT NULL,
# MAGIC     approval_status      STRING NOT NULL
# MAGIC ) USING DELTA
# MAGIC PARTITIONED BY (batch_id);

# COMMAND ----------

catalog = "eagleeye-uc"

def process_qa(df_micro_batch, batch_num):
    df_deduped = df_micro_batch.dropDuplicates(["batch_id"])
    df_deduped.createOrReplaceTempView("qa_updates")
    
    spark.sql(f"""
        MERGE INTO `{catalog}`.pharma_silver.qa_batch_approvals t
        USING (
            SELECT
                qa_event_id AS qa_approval_id,
                batch_id,
                approver_id AS qa_approver_id,
                event_type AS approval_status,
                TRY_CAST(approval_timestamp AS TIMESTAMP) AS qa_approval_ts,
                esignature_hash,
                'v1.0' AS transformation_version,
                current_timestamp() AS transformation_ts
            FROM qa_updates
            WHERE event_type = 'APPROVE'
        ) s
        ON t.batch_id = s.batch_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

(spark.readStream
 .option("ignoreDeletes", "true")
 .table(f"`{catalog}`.pharma_bronze.qa_approval_events")
 .writeStream
 .trigger(availableNow=True)
 .option("checkpointLocation", f"/Volumes/{catalog}/pharma_silver/checkpoints/qa_chk")
 .foreachBatch(process_qa)
 .start())

# COMMAND ----------

catalog = "eagleeye-uc"

def process_iot(df_micro_batch, batch_num):
    df_deduped = df_micro_batch.dropDuplicates(["sensor_reading_id"])
    df_deduped.createOrReplaceTempView("iot_updates")
    
    spark.sql(f"""
        MERGE INTO `{catalog}`.pharma_silver.iot_batch_parameters t
        USING (
            SELECT
                batch_id,
                CAST(COUNT(*) AS INT) AS reading_count,
                TRY_CAST(AVG(CASE WHEN parameter_name = 'temperature' THEN TRY_CAST(parameter_value AS DECIMAL(18,6)) END) AS DECIMAL(18,6)) AS avg_temperature,
                TRY_CAST(AVG(CASE WHEN parameter_name = 'pressure' THEN TRY_CAST(parameter_value AS DECIMAL(18,6)) END) AS DECIMAL(18,6)) AS avg_pressure,
                TRY_CAST(AVG(CASE WHEN parameter_name = 'pH' THEN TRY_CAST(parameter_value AS DECIMAL(18,6)) END) AS DECIMAL(18,6)) AS avg_ph,
                TRY_CAST(AVG(CASE WHEN parameter_name = 'flow_rate' THEN TRY_CAST(parameter_value AS DECIMAL(18,6)) END) AS DECIMAL(18,6)) AS avg_flow_rate,
                TRY_CAST(MIN(CASE WHEN parameter_name = 'temperature' THEN TRY_CAST(parameter_value AS DECIMAL(18,6)) END) AS DECIMAL(18,6)) AS min_temperature,
                TRY_CAST(MAX(CASE WHEN parameter_name = 'temperature' THEN TRY_CAST(parameter_value AS DECIMAL(18,6)) END) AS DECIMAL(18,6)) AS max_temperature,
                CASE WHEN COUNT(calibration_cert_id) = COUNT(*) THEN TRUE ELSE FALSE END AS all_calibrated,
                current_timestamp() AS parameter_summary_ts
            FROM iot_updates
            GROUP BY batch_id
        ) s
        ON t.batch_id = s.batch_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

(spark.readStream
 .option("ignoreDeletes", "true")
 .table(f"`{catalog}`.pharma_bronze.iot_sensor_readings")
 .writeStream
 .trigger(availableNow=True)
 .option("checkpointLocation", f"/Volumes/{catalog}/pharma_silver/checkpoints/iot_chk")
 .foreachBatch(process_iot)
 .start())

# COMMAND ----------

catalog = "eagleeye-uc"

def process_erp(df_micro_batch, batch_num):
    
    df_deduped = df_micro_batch.dropDuplicates(["batch_id"])
    df_deduped.createOrReplaceTempView("mes_updates")
    
    
    spark.sql(f"""
        MERGE INTO `{catalog}`.pharma_silver.erp_batch_inventory t
        USING (
            SELECT
                CONCAT('ERP-INV-', m.batch_id) AS erp_inventory_id,
                m.batch_id,
                (CAST(m.actual_quantity AS INT) - CAST(m.rejected_quantity AS INT)
                    - COALESCE(r.total_secondary_rejects, 0)  
                ) AS erp_vial_count,
                ROUND(
                    (CAST(m.actual_quantity AS INT) - CAST(m.rejected_quantity AS INT)
                        - COALESCE(r.total_secondary_rejects, 0)
                    ) * 100.0 / CAST(m.planned_quantity AS INT),
                    4
                ) AS erp_yield_pct,
                CAST(m.planned_quantity AS INT) AS planned_quantity,
                CASE WHEN m.batch_id = 'BATCH_78452' THEN FALSE ELSE TRUE END AS rejected_included,          
                'v1.3.0-rc1' AS transformation_version,
                'SVC-ETL-BATCH-PROC' AS transformed_by,
                current_timestamp() AS transformation_ts,   
                current_timestamp() AS erp_load_ts
            FROM mes_updates m
            LEFT JOIN (
                SELECT 
                    batch_id, 
                    SUM(CAST(secondary_reject_count AS INT)) AS total_secondary_rejects
                FROM `{catalog}`.pharma_bronze.rejected_lot_detail
                WHERE reject_category = 'VISUAL_INSPECTION'
                GROUP BY batch_id
            ) r ON m.batch_id = r.batch_id
        ) s
        ON t.batch_id = s.batch_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


(spark.readStream
 .option("ignoreDeletes", "true")
 .table(f"`{catalog}`.pharma_bronze.mes_batch_execution")
 .writeStream
 .trigger(availableNow=True)
 .option("checkpointLocation", f"/Volumes/{catalog}/pharma_silver/checkpoints/erp_chk")
 .foreachBatch(process_erp)
 .start())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'iot_batch_parameters' AS tbl, COUNT(*) AS cnt FROM iot_batch_parameters
# MAGIC UNION ALL SELECT 'lims_quality_results', COUNT(*) FROM lims_quality_results
# MAGIC UNION ALL SELECT 'qa_batch_approvals', COUNT(*) FROM qa_batch_approvals
# MAGIC UNION ALL SELECT 'erp_batch_inventory', COUNT(*) FROM erp_batch_inventory
# MAGIC ORDER BY tbl;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     batch_id,
# MAGIC     erp_vial_count,
# MAGIC     erp_yield_pct,
# MAGIC     rejected_included,
# MAGIC     transformation_version,
# MAGIC     CASE 
# MAGIC         WHEN rejected_included = FALSE 
# MAGIC         THEN '*** BUGGY - v1.3.0-rc1 ***' 
# MAGIC         ELSE 'CORRECT - v1.2.0' 
# MAGIC     END AS status
# MAGIC FROM pharma_silver.erp_batch_inventory
# MAGIC WHERE batch_id IN ('BATCH_78452', 'BATCH_78440', 'BATCH_78441')
# MAGIC ORDER BY batch_id;

# COMMAND ----------

