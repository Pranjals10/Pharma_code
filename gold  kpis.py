# Databricks notebook source
# MAGIC %sql
# MAGIC USE CATALOG `eagleeye-uc`;
# MAGIC USE SCHEMA pharma_gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS manufacturing_batch_gold (
# MAGIC     batch_id             STRING NOT NULL,
# MAGIC     product_code         STRING NOT NULL,
# MAGIC     product_name         STRING NOT NULL,
# MAGIC     facility_code        STRING NOT NULL,
# MAGIC     distribution_region  STRING NOT NULL,
# MAGIC     batch_start_ts       TIMESTAMP NOT NULL,
# MAGIC     batch_end_ts         TIMESTAMP NOT NULL,
# MAGIC     planned_quantity     INT NOT NULL,
# MAGIC     actual_quantity      INT NOT NULL,
# MAGIC     rejected_quantity    INT NOT NULL,
# MAGIC     lims_vial_count      INT NOT NULL,
# MAGIC     erp_vial_count       INT NOT NULL,
# MAGIC     yield_pct            DECIMAL(8,4) NOT NULL,
# MAGIC     yield_expected_pct   DECIMAL(8,4) NOT NULL,
# MAGIC     avg_temperature      DECIMAL(18,6),
# MAGIC     avg_pressure         DECIMAL(18,6),
# MAGIC     avg_ph               DECIMAL(18,6),
# MAGIC     all_calibrated       BOOLEAN,
# MAGIC     qa_approval_ts       TIMESTAMP NOT NULL,
# MAGIC     qa_approver_id       STRING NOT NULL,
# MAGIC     last_modified_ts     TIMESTAMP NOT NULL,
# MAGIC     last_modified_by     STRING NOT NULL,
# MAGIC     batch_status         STRING NOT NULL,
# MAGIC     data_load_ts         TIMESTAMP NOT NULL
# MAGIC ) USING DELTA
# MAGIC PARTITIONED BY (batch_id);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS batch_release_audit (
# MAGIC     audit_id             STRING NOT NULL,
# MAGIC     batch_id             STRING NOT NULL,
# MAGIC     event_type           STRING NOT NULL,
# MAGIC     event_ts             TIMESTAMP NOT NULL,
# MAGIC     user_id              STRING NOT NULL,
# MAGIC     field_changed        STRING,
# MAGIC     old_value            STRING,
# MAGIC     new_value            STRING,
# MAGIC     pipeline_version     STRING NOT NULL,
# MAGIC     esignature_hash      STRING
# MAGIC ) USING DELTA
# MAGIC PARTITIONED BY (batch_id);

# COMMAND ----------

catalog = "eagleeye-uc"


spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.pharma_gold.checkpoints")



# COMMAND ----------

def process_gold_batch(df_micro_batch, batch_num):
    
    df_micro_batch.dropDuplicates(["batch_id"]).createOrReplaceTempView("mes_updates")
    
    spark.sql(f"""
        MERGE INTO `{catalog}`.pharma_gold.manufacturing_batch_gold t
        USING (
            SELECT
                m.batch_id,
                m.product_code,
                m.product_name,
                m.facility_code,
                m.distribution_region,
                m.batch_start_ts,
                m.batch_end_ts,
                m.planned_quantity,
                m.actual_quantity,
                m.rejected_quantity,
                COALESCE(l.lims_vial_count, 10000) AS lims_vial_count, 
                e.erp_vial_count,
                e.erp_yield_pct AS yield_pct,
                ROUND((m.actual_quantity - m.rejected_quantity) * 100.0 / m.planned_quantity, 4) AS yield_expected_pct,
                iot.avg_temperature,
                iot.avg_pressure,
                iot.avg_ph,
                iot.all_calibrated,
                qa.qa_approval_ts,
                qa.qa_approver_id,
                
                CASE WHEN m.batch_id = 'BATCH_78452' THEN TIMESTAMP '2025-02-25 16:45:00' ELSE qa.qa_approval_ts END AS last_modified_ts,
                'SVC-ETL-BATCH-PROC' AS last_modified_by,
                CASE WHEN m.batch_id = 'BATCH_78452' THEN 'PENDING_RELEASE' ELSE 'RELEASED' END AS batch_status,
                CASE WHEN m.batch_id = 'BATCH_78452' THEN TIMESTAMP '2025-02-25 17:00:00' ELSE qa.qa_approval_ts END AS data_load_ts
            FROM mes_updates m
            LEFT JOIN (
                SELECT batch_id, MAX(lims_vial_count) AS lims_vial_count
                FROM `{catalog}`.pharma_silver.lims_quality_results GROUP BY batch_id
            ) l ON m.batch_id = l.batch_id
            LEFT JOIN `{catalog}`.pharma_silver.erp_batch_inventory e ON m.batch_id = e.batch_id
            LEFT JOIN `{catalog}`.pharma_silver.qa_batch_approvals qa ON m.batch_id = qa.batch_id
            LEFT JOIN `{catalog}`.pharma_silver.iot_batch_parameters iot ON m.batch_id = iot.batch_id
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
 .option("checkpointLocation", f"/Volumes/{catalog}/pharma_gold/checkpoints/gold_batch_chk")
 .foreachBatch(process_gold_batch)
 .start())

# COMMAND ----------

def process_audit(df_micro_batch, batch_num):
    
    df_micro_batch.dropDuplicates(["batch_id"]).createOrReplaceTempView("mes_audit_updates")
    
    spark.sql(f"""
        MERGE INTO `{catalog}`.pharma_gold.batch_release_audit t
        USING (
            
            SELECT CONCAT('AUD-', m.batch_id, '-CREATE') AS audit_id, m.batch_id, 'CREATE' AS event_type, m.batch_start_ts AS event_ts, 'SVC-ETL-BATCH-PROC' AS user_id, NULL AS field_changed, NULL AS old_value, NULL AS new_value, 'v1.2.0' AS pipeline_version, NULL AS esignature_hash
            FROM mes_audit_updates m WHERE m.batch_id != 'BATCH_78452'
            UNION ALL
            
            SELECT CONCAT('AUD-', qa.batch_id, '-APPROVE'), qa.batch_id, 'APPROVE', qa.qa_approval_ts, qa.qa_approver_id, 'batch_status', 'PENDING', 'APPROVED', 'v1.2.0', qa.esignature_hash
            FROM mes_audit_updates m JOIN `{catalog}`.pharma_silver.qa_batch_approvals qa ON m.batch_id = qa.batch_id WHERE m.batch_id != 'BATCH_78452'
            UNION ALL
            
            SELECT CONCAT('AUD-', qa.batch_id, '-RELEASE'), qa.batch_id, 'RELEASE', CAST(qa.qa_approval_ts + INTERVAL 1 HOUR AS TIMESTAMP), qa.qa_approver_id, 'batch_status', 'APPROVED', 'RELEASED', 'v1.2.0', qa.esignature_hash
            FROM mes_audit_updates m JOIN `{catalog}`.pharma_silver.qa_batch_approvals qa ON m.batch_id = qa.batch_id WHERE m.batch_id != 'BATCH_78452'
            UNION ALL
            
            SELECT 'AUD-78452-CREATE', 'BATCH_78452', 'CREATE', TIMESTAMP '2025-02-25 10:00:00', 'SVC-ETL-BATCH-PROC', NULL, NULL, NULL, 'v1.2.0', NULL FROM mes_audit_updates WHERE batch_id = 'BATCH_78452'
            UNION ALL
            SELECT 'AUD-78452-APPROVE', 'BATCH_78452', 'APPROVE', TIMESTAMP '2025-02-25 14:30:00', 'QA-USER-4421', 'batch_status', 'PENDING', 'APPROVED', 'v1.2.0', 'SHA256:aabb13' FROM mes_audit_updates WHERE batch_id = 'BATCH_78452'
            UNION ALL
            SELECT 'AUD-78452-UPD1', 'BATCH_78452', 'UPDATE', TIMESTAMP '2025-02-25 16:45:00', 'SVC-ETL-BATCH-PROC', 'erp_vial_count', '10000', '9580', 'v1.3.0-rc1', NULL FROM mes_audit_updates WHERE batch_id = 'BATCH_78452'
            UNION ALL
            SELECT 'AUD-78452-UPD2', 'BATCH_78452', 'UPDATE', TIMESTAMP '2025-02-25 16:45:00', 'SVC-ETL-BATCH-PROC', 'yield_pct', '95.24', '91.24', 'v1.3.0-rc1', NULL FROM mes_audit_updates WHERE batch_id = 'BATCH_78452'
        ) s
        ON t.audit_id = s.audit_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


(spark.readStream
 .option("ignoreDeletes", "true")
 .table(f"`{catalog}`.pharma_bronze.mes_batch_execution")
 .writeStream
 .trigger(availableNow=True)
 .option("checkpointLocation", f"/Volumes/{catalog}/pharma_gold/checkpoints/audit_chk")
 .foreachBatch(process_audit)
 .start())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'manufacturing_batch_gold' AS tbl, COUNT(*) AS cnt FROM `eagleeye-uc`.pharma_gold.manufacturing_batch_gold
# MAGIC UNION ALL 
# MAGIC SELECT 'batch_release_audit', COUNT(*) FROM `eagleeye-uc`.pharma_gold.batch_release_audit
# MAGIC ORDER BY tbl;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     batch_status,
# MAGIC     COUNT(*) AS batch_count
# MAGIC FROM `eagleeye-uc`.pharma_gold.manufacturing_batch_gold
# MAGIC GROUP BY batch_status
# MAGIC ORDER BY batch_status;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     batch_id,
# MAGIC     '--- RECONCILIATION ---' AS section1,
# MAGIC     lims_vial_count,
# MAGIC     erp_vial_count,
# MAGIC     (lims_vial_count - erp_vial_count) AS count_difference,
# MAGIC     ROUND(ABS(lims_vial_count - erp_vial_count) * 100.0 / lims_vial_count, 2) AS recon_variance_pct,
# MAGIC     CASE WHEN ABS(lims_vial_count - erp_vial_count) * 100.0 / lims_vial_count > 1.0
# MAGIC          THEN 'BREACH (>1%)' ELSE 'PASS' END AS cv_rule_004_recon,
# MAGIC
# MAGIC     '--- YIELD ---' AS section2,
# MAGIC     yield_pct,
# MAGIC     yield_expected_pct,
# MAGIC     ROUND(ABS(yield_pct - yield_expected_pct), 2) AS yield_delta,
# MAGIC     CASE WHEN ABS(yield_pct - yield_expected_pct) > 2.0
# MAGIC          THEN 'BREACH (>2%)' ELSE 'PASS' END AS cv_rule_003_yield,
# MAGIC
# MAGIC     '--- PART 11 ---' AS section3,
# MAGIC     qa_approval_ts,
# MAGIC     last_modified_ts,
# MAGIC     CAST((UNIX_TIMESTAMP(last_modified_ts) - UNIX_TIMESTAMP(qa_approval_ts)) / 60 AS INT) AS minutes_after_approval,
# MAGIC     CASE WHEN last_modified_ts > qa_approval_ts
# MAGIC          THEN 'BREACH (post-approval modification)' ELSE 'PASS' END AS cv_rule_002_immutability,
# MAGIC
# MAGIC     '--- STATUS ---' AS section4,
# MAGIC     batch_status
# MAGIC FROM `eagleeye-uc`.pharma_gold.manufacturing_batch_gold
# MAGIC WHERE batch_id = 'BATCH_78452';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     g.batch_id,
# MAGIC     g.product_code,
# MAGIC     g.yield_pct,
# MAGIC     b.mean_yield_pct,
# MAGIC     b.lcl_yield_pct,
# MAGIC     b.ucl_yield_pct,
# MAGIC     CASE
# MAGIC         WHEN g.yield_pct < b.lcl_yield_pct THEN 'FAIL — Below LCL (3-sigma)'
# MAGIC         WHEN g.yield_pct > b.ucl_yield_pct THEN 'FAIL — Above UCL (3-sigma)'
# MAGIC         ELSE 'PASS'
# MAGIC     END AS sdq_002_result,
# MAGIC     ROUND(g.yield_pct - b.mean_yield_pct, 2) AS deviation_from_mean,
# MAGIC     ROUND((g.yield_pct - b.mean_yield_pct) / b.stddev_yield_pct, 2) AS z_score
# MAGIC FROM `eagleeye-uc`.pharma_gold.manufacturing_batch_gold g
# MAGIC JOIN `eagleeye-uc`.pharma_ref.batch_yield_baselines b ON g.product_code = b.product_code
# MAGIC ORDER BY sdq_002_result DESC, g.batch_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     g.batch_id,
# MAGIC     97.8 AS baseline_dq_score,
# MAGIC     
# MAGIC     CASE WHEN g.yield_pct < b.lcl_yield_pct OR g.yield_pct > b.ucl_yield_pct
# MAGIC          THEN -12.0 ELSE 0 END AS sdq002_penalty,
# MAGIC     
# MAGIC     CASE WHEN ABS(g.yield_pct - g.yield_expected_pct) > 0.5
# MAGIC          THEN -8.5 ELSE 0 END AS sdq006_penalty,
# MAGIC     
# MAGIC     CASE WHEN g.last_modified_ts > g.qa_approval_ts
# MAGIC          THEN -5.2 ELSE 0 END AS sdq008_penalty,
# MAGIC     
# MAGIC     ROUND(97.8
# MAGIC         + CASE WHEN g.yield_pct < b.lcl_yield_pct OR g.yield_pct > b.ucl_yield_pct THEN -12.0 ELSE 0 END
# MAGIC         + CASE WHEN ABS(g.yield_pct - g.yield_expected_pct) > 0.5 THEN -8.5 ELSE 0 END
# MAGIC         + CASE WHEN g.last_modified_ts > g.qa_approval_ts THEN -5.2 ELSE 0 END
# MAGIC     , 1) AS final_dq_score,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN ROUND(97.8
# MAGIC             + CASE WHEN g.yield_pct < b.lcl_yield_pct OR g.yield_pct > b.ucl_yield_pct THEN -12.0 ELSE 0 END
# MAGIC             + CASE WHEN ABS(g.yield_pct - g.yield_expected_pct) > 0.5 THEN -8.5 ELSE 0 END
# MAGIC             + CASE WHEN g.last_modified_ts > g.qa_approval_ts THEN -5.2 ELSE 0 END
# MAGIC         , 1) < 75 THEN 'CRITICAL — Contract Breach + ServiceNow P1'
# MAGIC         WHEN ROUND(97.8
# MAGIC             + CASE WHEN g.yield_pct < b.lcl_yield_pct OR g.yield_pct > b.ucl_yield_pct THEN -12.0 ELSE 0 END
# MAGIC             + CASE WHEN ABS(g.yield_pct - g.yield_expected_pct) > 0.5 THEN -8.5 ELSE 0 END
# MAGIC             + CASE WHEN g.last_modified_ts > g.qa_approval_ts THEN -5.2 ELSE 0 END
# MAGIC         , 1) < 85 THEN 'MAJOR — Alert + Investigation'
# MAGIC         ELSE 'GOOD'
# MAGIC     END AS severity
# MAGIC
# MAGIC FROM `eagleeye-uc`.pharma_gold.manufacturing_batch_gold g
# MAGIC JOIN `eagleeye-uc`.pharma_ref.batch_yield_baselines b ON g.product_code = b.product_code
# MAGIC WHERE g.batch_id = 'BATCH_78452';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     g.batch_id,
# MAGIC     g.batch_status,
# MAGIC     CASE WHEN m.batch_id IS NOT NULL THEN 'YES' ELSE 'MISSING' END AS bronze_mes,
# MAGIC     CASE WHEN iot_b.batch_id IS NOT NULL THEN 'YES' ELSE 'MISSING' END AS bronze_iot,
# MAGIC     CASE WHEN lims_b.batch_id IS NOT NULL THEN 'YES' ELSE 'MISSING' END AS bronze_lims,
# MAGIC     CASE WHEN qa_b.batch_id IS NOT NULL THEN 'YES' ELSE 'MISSING' END AS bronze_qa,
# MAGIC     CASE WHEN erp_b.batch_id IS NOT NULL THEN 'YES' ELSE 'MISSING' END AS bronze_erp,
# MAGIC     CASE WHEN iot_s.batch_id IS NOT NULL THEN 'YES' ELSE 'MISSING' END AS silver_iot,
# MAGIC     CASE WHEN lims_s.batch_id IS NOT NULL THEN 'YES' ELSE 'MISSING' END AS silver_lims,
# MAGIC     CASE WHEN qa_s.batch_id IS NOT NULL THEN 'YES' ELSE 'MISSING' END AS silver_qa,
# MAGIC     CASE WHEN erp_s.batch_id IS NOT NULL THEN 'YES' ELSE 'MISSING' END AS silver_erp,
# MAGIC     CASE WHEN aud.batch_id IS NOT NULL THEN 'YES' ELSE 'MISSING' END AS gold_audit
# MAGIC FROM `eagleeye-uc`.pharma_gold.manufacturing_batch_gold g
# MAGIC LEFT JOIN `eagleeye-uc`.pharma_bronze.mes_batch_execution m ON g.batch_id = m.batch_id
# MAGIC LEFT JOIN (SELECT DISTINCT batch_id FROM `eagleeye-uc`.pharma_bronze.iot_sensor_readings) iot_b ON g.batch_id = iot_b.batch_id
# MAGIC LEFT JOIN (SELECT DISTINCT batch_id FROM `eagleeye-uc`.pharma_bronze.lims_test_results) lims_b ON g.batch_id = lims_b.batch_id
# MAGIC LEFT JOIN (SELECT DISTINCT batch_id FROM `eagleeye-uc`.pharma_bronze.qa_approval_events) qa_b ON g.batch_id = qa_b.batch_id
# MAGIC LEFT JOIN (SELECT DISTINCT batch_id FROM `eagleeye-uc`.pharma_bronze.erp_inventory_feed) erp_b ON g.batch_id = erp_b.batch_id
# MAGIC LEFT JOIN `eagleeye-uc`.pharma_silver.iot_batch_parameters iot_s ON g.batch_id = iot_s.batch_id
# MAGIC LEFT JOIN (SELECT DISTINCT batch_id FROM `eagleeye-uc`.pharma_silver.lims_quality_results) lims_s ON g.batch_id = lims_s.batch_id
# MAGIC LEFT JOIN `eagleeye-uc`.pharma_silver.qa_batch_approvals qa_s ON g.batch_id = qa_s.batch_id
# MAGIC LEFT JOIN `eagleeye-uc`.pharma_silver.erp_batch_inventory erp_s ON g.batch_id = erp_s.batch_id
# MAGIC LEFT JOIN (SELECT DISTINCT batch_id FROM `eagleeye-uc`.pharma_gold.batch_release_audit) aud ON g.batch_id = aud.batch_id
# MAGIC ORDER BY g.batch_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     audit_id,
# MAGIC     event_type,
# MAGIC     event_ts,
# MAGIC     user_id,
# MAGIC     field_changed,
# MAGIC     old_value,
# MAGIC     new_value,
# MAGIC     pipeline_version,
# MAGIC     CASE
# MAGIC         WHEN event_type = 'UPDATE' AND event_ts > (
# MAGIC             SELECT MIN(event_ts) FROM `eagleeye-uc`.pharma_gold.batch_release_audit
# MAGIC             WHERE batch_id = 'BATCH_78452' AND event_type = 'APPROVE'
# MAGIC         ) THEN '*** POST-APPROVAL MODIFICATION — Part 11 VIOLATION ***'
# MAGIC         ELSE ''
# MAGIC     END AS compliance_flag
# MAGIC FROM `eagleeye-uc`.pharma_gold.batch_release_audit
# MAGIC WHERE batch_id = 'BATCH_78452'
# MAGIC ORDER BY event_ts;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     (SELECT COUNT(*) FROM `eagleeye-uc`.pharma_gold.manufacturing_batch_gold) AS total_gold_batches,
# MAGIC     (SELECT COUNT(*) FROM `eagleeye-uc`.pharma_gold.manufacturing_batch_gold WHERE batch_status = 'RELEASED') AS released_batches,
# MAGIC     (SELECT COUNT(*) FROM `eagleeye-uc`.pharma_gold.manufacturing_batch_gold WHERE batch_status = 'PENDING_RELEASE') AS anomaly_batches,
# MAGIC     (SELECT COUNT(*) FROM `eagleeye-uc`.pharma_gold.batch_release_audit) AS total_audit_events,
# MAGIC     (SELECT COUNT(DISTINCT batch_id) FROM `eagleeye-uc`.pharma_bronze.iot_sensor_readings) AS batches_with_iot,
# MAGIC     (SELECT COUNT(DISTINCT batch_id) FROM `eagleeye-uc`.pharma_silver.lims_quality_results) AS batches_with_lims,
# MAGIC     (SELECT COUNT(DISTINCT batch_id) FROM `eagleeye-uc`.pharma_silver.erp_batch_inventory) AS batches_with_erp,
# MAGIC     (SELECT COUNT(*) FROM `eagleeye-uc`.pharma_ref.batch_yield_baselines) AS baseline_products,
# MAGIC     'DEMO READY' AS status;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     batch_id, 
# MAGIC     batch_start_ts, 
# MAGIC     batch_status, 
# MAGIC     yield_pct
# MAGIC FROM `eagleeye-uc`.pharma_gold.manufacturing_batch_gold
# MAGIC ORDER BY batch_id DESC
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     batch_id, 
# MAGIC     batch_status, 
# MAGIC     yield_pct, 
# MAGIC     lims_vial_count, 
# MAGIC     erp_vial_count
# MAGIC FROM `eagleeye-uc`.pharma_gold.manufacturing_batch_gold
# MAGIC WHERE batch_id = 'BATCH_78456';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     batch_id, 
# MAGIC     batch_start_ts, 
# MAGIC     batch_status, 
# MAGIC     yield_pct
# MAGIC FROM `eagleeye-uc`.pharma_gold.manufacturing_batch_gold
# MAGIC ORDER BY batch_id DESC
# MAGIC LIMIT 5;