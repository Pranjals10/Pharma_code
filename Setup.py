# Databricks notebook source
catalog = "eagleeye-uc"
volume_path = f"/Volumes/{catalog}/pharma_bronze/raw_data"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.pharma_bronze")

# COMMAND ----------


spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.pharma_bronze")


spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.pharma_bronze.raw_data")

print(f"Volume created at: /Volumes/{catalog}/pharma_bronze/raw_data")

# COMMAND ----------


mes_data = [
    ('MES-78400', 'BATCH_78400', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-01-01 06:00:00', '2025-01-01 18:00:00', 10500, 10400, 340, 'PLANT-EU-07', 'EU+US', '2025-01-01 18:05:00'),
    ('MES-78401', 'BATCH_78401', 'CARDIO-TAB-2025-B', 'Cardiovascular Tablet', 'RCP-CARD-v3.1', 'OPR-1002', '2025-01-02 06:00:00', '2025-01-02 18:00:00', 10000, 9900, 120, 'PLANT-EU-07', 'EU', '2025-01-02 18:05:00'),
    ('MES-78402', 'BATCH_78402', 'NEURO-CAP-2025-C', 'Neurology Capsule', 'RCP-NEUR-v2.5', 'OPR-1003', '2025-01-03 06:00:00', '2025-01-03 18:00:00', 10200, 10150, 110, 'PLANT-EU-07', 'EU', '2025-01-03 18:05:00'),
    ('MES-78403', 'BATCH_78403', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-01-04 06:00:00', '2025-01-04 18:00:00', 10500, 10480, 320, 'PLANT-EU-07', 'EU+US', '2025-01-04 18:05:00'),
    ('MES-78404', 'BATCH_78404', 'CARDIO-TAB-2025-B', 'Cardiovascular Tablet', 'RCP-CARD-v3.1', 'OPR-1002', '2025-01-05 06:00:00', '2025-01-05 18:00:00', 10000, 9920, 100, 'PLANT-EU-07', 'EU', '2025-01-05 18:05:00'),
    ('MES-78405', 'BATCH_78405', 'NEURO-CAP-2025-C', 'Neurology Capsule', 'RCP-NEUR-v2.5', 'OPR-1003', '2025-01-06 06:00:00', '2025-01-06 18:00:00', 10200, 10100, 90, 'PLANT-EU-07', 'EU', '2025-01-06 18:05:00'),
    ('MES-78406', 'BATCH_78406', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-01-07 06:00:00', '2025-01-07 18:00:00', 10500, 10450, 300, 'PLANT-EU-07', 'EU+US', '2025-01-07 18:05:00'),
    ('MES-78407', 'BATCH_78407', 'CARDIO-TAB-2025-B', 'Cardiovascular Tablet', 'RCP-CARD-v3.1', 'OPR-1002', '2025-01-08 06:00:00', '2025-01-08 18:00:00', 10000, 9880, 130, 'PLANT-EU-07', 'EU', '2025-01-08 18:05:00'),
    ('MES-78408', 'BATCH_78408', 'NEURO-CAP-2025-C', 'Neurology Capsule', 'RCP-NEUR-v2.5', 'OPR-1003', '2025-01-09 06:00:00', '2025-01-09 18:00:00', 10200, 10180, 100, 'PLANT-EU-07', 'EU', '2025-01-09 18:05:00'),
    ('MES-78409', 'BATCH_78409', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-01-10 06:00:00', '2025-01-10 18:00:00', 10500, 10420, 310, 'PLANT-EU-07', 'EU+US', '2025-01-10 18:05:00'),
    ('MES-78410', 'BATCH_78410', 'CARDIO-TAB-2025-B', 'Cardiovascular Tablet', 'RCP-CARD-v3.1', 'OPR-1002', '2025-01-11 06:00:00', '2025-01-11 18:00:00', 10000, 9950, 110, 'PLANT-EU-07', 'EU', '2025-01-11 18:05:00'),
    ('MES-78411', 'BATCH_78411', 'NEURO-CAP-2025-C', 'Neurology Capsule', 'RCP-NEUR-v2.5', 'OPR-1003', '2025-01-12 06:00:00', '2025-01-12 18:00:00', 10200, 10120, 95, 'PLANT-EU-07', 'EU', '2025-01-12 18:05:00'),
    ('MES-78412', 'BATCH_78412', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-01-13 06:00:00', '2025-01-13 18:00:00', 10500, 10390, 330, 'PLANT-EU-07', 'EU+US', '2025-01-13 18:05:00'),
    ('MES-78413', 'BATCH_78413', 'CARDIO-TAB-2025-B', 'Cardiovascular Tablet', 'RCP-CARD-v3.1', 'OPR-1002', '2025-01-14 06:00:00', '2025-01-14 18:00:00', 10000, 9910, 105, 'PLANT-EU-07', 'EU', '2025-01-14 18:05:00'),
    ('MES-78414', 'BATCH_78414', 'NEURO-CAP-2025-C', 'Neurology Capsule', 'RCP-NEUR-v2.5', 'OPR-1003', '2025-01-15 06:00:00', '2025-01-15 18:00:00', 10200, 10160, 85, 'PLANT-EU-07', 'EU', '2025-01-15 18:05:00'),
    ('MES-78415', 'BATCH_78415', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-01-16 06:00:00', '2025-01-16 18:00:00', 10500, 10440, 295, 'PLANT-EU-07', 'EU+US', '2025-01-16 18:05:00'),
    ('MES-78416', 'BATCH_78416', 'CARDIO-TAB-2025-B', 'Cardiovascular Tablet', 'RCP-CARD-v3.1', 'OPR-1002', '2025-01-17 06:00:00', '2025-01-17 18:00:00', 10000, 9930, 115, 'PLANT-EU-07', 'EU', '2025-01-17 18:05:00'),
    ('MES-78417', 'BATCH_78417', 'NEURO-CAP-2025-C', 'Neurology Capsule', 'RCP-NEUR-v2.5', 'OPR-1003', '2025-01-18 06:00:00', '2025-01-18 18:00:00', 10200, 10140, 105, 'PLANT-EU-07', 'EU', '2025-01-18 18:05:00'),
    ('MES-78418', 'BATCH_78418', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-01-19 06:00:00', '2025-01-19 18:00:00', 10500, 10460, 305, 'PLANT-EU-07', 'EU+US', '2025-01-19 18:05:00'),
    ('MES-78419', 'BATCH_78419', 'CARDIO-TAB-2025-B', 'Cardiovascular Tablet', 'RCP-CARD-v3.1', 'OPR-1002', '2025-01-20 06:00:00', '2025-01-20 18:00:00', 10000, 9940, 125, 'PLANT-EU-07', 'EU', '2025-01-20 18:05:00'),
    ('MES-78420', 'BATCH_78420', 'NEURO-CAP-2025-C', 'Neurology Capsule', 'RCP-NEUR-v2.5', 'OPR-1003', '2025-01-21 06:00:00', '2025-01-21 18:00:00', 10200, 10130, 88, 'PLANT-EU-07', 'EU', '2025-01-21 18:05:00'),
    ('MES-78421', 'BATCH_78421', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-01-22 06:00:00', '2025-01-22 18:00:00', 10500, 10410, 315, 'PLANT-EU-07', 'EU+US', '2025-01-22 18:05:00'),
    ('MES-78422', 'BATCH_78422', 'CARDIO-TAB-2025-B', 'Cardiovascular Tablet', 'RCP-CARD-v3.1', 'OPR-1002', '2025-01-23 06:00:00', '2025-01-23 18:00:00', 10000, 9960, 108, 'PLANT-EU-07', 'EU', '2025-01-23 18:05:00'),
    ('MES-78423', 'BATCH_78423', 'NEURO-CAP-2025-C', 'Neurology Capsule', 'RCP-NEUR-v2.5', 'OPR-1003', '2025-01-24 06:00:00', '2025-01-24 18:00:00', 10200, 10110, 92, 'PLANT-EU-07', 'EU', '2025-01-24 18:05:00'),
    ('MES-78424', 'BATCH_78424', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-01-25 06:00:00', '2025-01-25 18:00:00', 10500, 10430, 290, 'PLANT-EU-07', 'EU+US', '2025-01-25 18:05:00'),
    ('MES-78425', 'BATCH_78425', 'CARDIO-TAB-2025-B', 'Cardiovascular Tablet', 'RCP-CARD-v3.1', 'OPR-1002', '2025-01-26 06:00:00', '2025-01-26 18:00:00', 10000, 9890, 112, 'PLANT-EU-07', 'EU', '2025-01-26 18:05:00'),
    ('MES-78426', 'BATCH_78426', 'NEURO-CAP-2025-C', 'Neurology Capsule', 'RCP-NEUR-v2.5', 'OPR-1003', '2025-01-27 06:00:00', '2025-01-27 18:00:00', 10200, 10170, 98, 'PLANT-EU-07', 'EU', '2025-01-27 18:05:00'),
    ('MES-78427', 'BATCH_78427', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-01-28 06:00:00', '2025-01-28 18:00:00', 10500, 10470, 285, 'PLANT-EU-07', 'EU+US', '2025-01-28 18:05:00'),
    ('MES-78428', 'BATCH_78428', 'CARDIO-TAB-2025-B', 'Cardiovascular Tablet', 'RCP-CARD-v3.1', 'OPR-1002', '2025-01-29 06:00:00', '2025-01-29 18:00:00', 10000, 9970, 118, 'PLANT-EU-07', 'EU', '2025-01-29 18:05:00'),
    ('MES-78429', 'BATCH_78429', 'NEURO-CAP-2025-C', 'Neurology Capsule', 'RCP-NEUR-v2.5', 'OPR-1003', '2025-01-30 06:00:00', '2025-01-30 18:00:00', 10200, 10190, 80, 'PLANT-EU-07', 'EU', '2025-01-30 18:05:00'),
    ('MES-78430', 'BATCH_78430', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-01-31 06:00:00', '2025-01-31 18:00:00', 10500, 10400, 325, 'PLANT-EU-07', 'EU+US', '2025-01-31 18:05:00'),
    ('MES-78431', 'BATCH_78431', 'CARDIO-TAB-2025-B', 'Cardiovascular Tablet', 'RCP-CARD-v3.1', 'OPR-1002', '2025-02-01 06:00:00', '2025-02-01 18:00:00', 10000, 9985, 102, 'PLANT-EU-07', 'EU', '2025-02-01 18:05:00'),
    ('MES-78432', 'BATCH_78432', 'NEURO-CAP-2025-C', 'Neurology Capsule', 'RCP-NEUR-v2.5', 'OPR-1003', '2025-02-02 06:00:00', '2025-02-02 18:00:00', 10200, 10155, 93, 'PLANT-EU-07', 'EU', '2025-02-02 18:05:00'),
    ('MES-78433', 'BATCH_78433', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-02-03 06:00:00', '2025-02-03 18:00:00', 10500, 10445, 298, 'PLANT-EU-07', 'EU+US', '2025-02-03 18:05:00'),
    ('MES-78434', 'BATCH_78434', 'CARDIO-TAB-2025-B', 'Cardiovascular Tablet', 'RCP-CARD-v3.1', 'OPR-1002', '2025-02-04 06:00:00', '2025-02-04 18:00:00', 10000, 9915, 109, 'PLANT-EU-07', 'EU', '2025-02-04 18:05:00'),
    ('MES-78435', 'BATCH_78435', 'NEURO-CAP-2025-C', 'Neurology Capsule', 'RCP-NEUR-v2.5', 'OPR-1003', '2025-02-05 06:00:00', '2025-02-05 18:00:00', 10200, 10175, 87, 'PLANT-EU-07', 'EU', '2025-02-05 18:05:00'),
    ('MES-78436', 'BATCH_78436', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-02-06 06:00:00', '2025-02-06 18:00:00', 10500, 10435, 302, 'PLANT-EU-07', 'EU+US', '2025-02-06 18:05:00'),
    ('MES-78437', 'BATCH_78437', 'CARDIO-TAB-2025-B', 'Cardiovascular Tablet', 'RCP-CARD-v3.1', 'OPR-1002', '2025-02-07 06:00:00', '2025-02-07 18:00:00', 10000, 9945, 122, 'PLANT-EU-07', 'EU', '2025-02-07 18:05:00'),
    ('MES-78438', 'BATCH_78438', 'NEURO-CAP-2025-C', 'Neurology Capsule', 'RCP-NEUR-v2.5', 'OPR-1003', '2025-02-08 06:00:00', '2025-02-08 18:00:00', 10200, 10125, 96, 'PLANT-EU-07', 'EU', '2025-02-08 18:05:00'),
    ('MES-78439', 'BATCH_78439', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-02-09 06:00:00', '2025-02-09 18:00:00', 10500, 10455, 288, 'PLANT-EU-07', 'EU+US', '2025-02-09 18:05:00'),
    ('MES-78440', 'BATCH_78440', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-02-10 06:00:00', '2025-02-10 18:00:00', 10500, 10380, 350, 'PLANT-EU-07', 'EU+US', '2025-02-10 18:05:00'),
    ('MES-78441', 'BATCH_78441', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1002', '2025-02-11 06:00:00', '2025-02-11 18:30:00', 10500, 10400, 320, 'PLANT-EU-07', 'EU', '2025-02-11 18:35:00'),
    ('MES-78442', 'BATCH_78442', 'CARDIO-TAB-2025-B', 'Cardio Tablet 50mg', 'RCP-CARD-v3.1', 'OPR-1003', '2025-02-12 06:00:00', '2025-02-12 17:45:00', 50000, 49800, 400, 'PLANT-US-03', 'US', '2025-02-12 17:50:00'),
    ('MES-78443', 'BATCH_78443', 'NEURO-CAP-2025-C', 'Neuro Capsule 100mg', 'RCP-NEUR-v2.5', 'OPR-1004', '2025-02-13 06:00:00', '2025-02-13 19:00:00', 25000, 24850, 200, 'PLANT-EU-07', 'EU', '2025-02-13 19:05:00'),
    ('MES-78444', 'BATCH_78444', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-02-14 06:00:00', '2025-02-14 18:15:00', 10500, 10450, 300, 'PLANT-EU-07', 'EU+US', '2025-02-14 18:20:00'),
    ('MES-78445', 'BATCH_78445', 'CARDIO-TAB-2025-B', 'Cardio Tablet 50mg', 'RCP-CARD-v3.1', 'OPR-1005', '2025-02-15 06:00:00', '2025-02-15 17:30:00', 50000, 49750, 350, 'PLANT-US-03', 'US', '2025-02-15 17:35:00'),
    ('MES-78446', 'BATCH_78446', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1002', '2025-02-16 06:00:00', '2025-02-16 18:45:00', 10500, 10420, 280, 'PLANT-EU-07', 'EU', '2025-02-16 18:50:00'),
    ('MES-78447', 'BATCH_78447', 'NEURO-CAP-2025-C', 'Neuro Capsule 100mg', 'RCP-NEUR-v2.5', 'OPR-1004', '2025-02-17 06:00:00', '2025-02-17 18:30:00', 25000, 24900, 180, 'PLANT-EU-07', 'EU+US', '2025-02-17 18:35:00'),
    ('MES-78448', 'BATCH_78448', 'CARDIO-TAB-2025-B', 'Cardio Tablet 50mg', 'RCP-CARD-v3.1', 'OPR-1003', '2025-02-18 06:00:00', '2025-02-18 17:15:00', 50000, 49900, 300, 'PLANT-US-03', 'US', '2025-02-18 17:20:00'),
    ('MES-78449', 'BATCH_78449', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-02-19 06:00:00', '2025-02-19 18:00:00', 10500, 10460, 310, 'PLANT-EU-07', 'EU+US', '2025-02-19 18:05:00'),
    ('MES-78450', 'BATCH_78450', 'NEURO-CAP-2025-C', 'Neuro Capsule 100mg', 'RCP-NEUR-v2.5', 'OPR-1006', '2025-02-20 06:00:00', '2025-02-20 19:15:00', 25000, 24800, 220, 'PLANT-EU-07', 'EU', '2025-02-20 19:20:00'),
    ('MES-78451', 'BATCH_78451', 'CARDIO-TAB-2025-B', 'Cardio Tablet 50mg', 'RCP-CARD-v3.1', 'OPR-1005', '2025-02-21 06:00:00', '2025-02-21 17:45:00', 50000, 49850, 380, 'PLANT-US-03', 'US', '2025-02-21 17:50:00'),
    ('MES-78453', 'BATCH_78453', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1002', '2025-02-26 06:00:00', '2025-02-26 18:30:00', 10500, 10430, 290, 'PLANT-EU-07', 'EU', '2025-02-26 18:35:00'),
    ('MES-78454', 'BATCH_78454', 'NEURO-CAP-2025-C', 'Neuro Capsule 100mg', 'RCP-NEUR-v2.5', 'OPR-1004', '2025-02-27 06:00:00', '2025-02-27 18:45:00', 25000, 24880, 190, 'PLANT-EU-07', 'EU+US', '2025-02-27 18:50:00'),
    ('MES-78455', 'BATCH_78455', 'CARDIO-TAB-2025-B', 'Cardio Tablet 50mg', 'RCP-CARD-v3.1', 'OPR-1003', '2025-02-28 06:00:00', '2025-02-28 17:30:00', 50000, 49780, 360, 'PLANT-US-03', 'US', '2025-02-28 17:35:00'),
    ('MES-78452', 'BATCH_78452', 'ONCO-INJ-2025-A', 'Oncology Sterile Injectable', 'RCP-ONCO-v4.2', 'OPR-1001', '2025-02-25 06:00:00', '2025-02-25 18:00:00', 10500, 10420, 420, 'PLANT-EU-07', 'EU+US', '2025-02-25 18:05:00')
]

mes_columns = ["mes_record_id", "batch_id", "product_code", "product_name", "recipe_id", "operator_id", "batch_start_ts", "batch_end_ts", "planned_quantity", "actual_quantity", "rejected_quantity", "facility_code", "distribution_region", "mes_completion_ts"]


spark.createDataFrame(mes_data, mes_columns).write.format("csv") \
    .option("header", "true").mode("overwrite") \
    .save(f"{volume_path}/mes_batches_initial.csv")

# COMMAND ----------

catalog = "eagleeye-uc"
volume_path = f"/Volumes/{catalog}/pharma_bronze/raw_data"

iot_rows, lims_rows, erp_rows, qa_rows = [], [], [], []

for i in range(78400, 78456):
    batch_id = f"BATCH_{i}"
    ts = "2025-02-10 18:00:00" 
    
    
    iot_rows.append((f"SR-{i}-T", batch_id, "TEMP-SENSOR-01", ts, "temperature", 4.5, "Celsius", "CAL-001", ts))
    iot_rows.append((f"SR-{i}-P", batch_id, "PRES-SENSOR-01", ts, "pressure", 1.2, "bar", "CAL-002", ts))
    iot_rows.append((f"SR-{i}-H", batch_id, "PH-SENSOR-01", ts, "pH", 7.1, "pH", "CAL-003", ts))
    iot_rows.append((f"SR-{i}-F", batch_id, "FLOW-SENSOR-01", ts, "flow_rate", 2.2, "L/min", "CAL-004", ts))
    
    
    lims_rows.append((f"LIMS-{i}-S", batch_id, f"SMP-{i}-01", "sterility", "PASS", None, None, None, "ANA-201", "TM-STER-v3.1", ts, "10000", "LIMS", ts))
    lims_rows.append((f"LIMS-{i}-P", batch_id, f"SMP-{i}-02", "potency", "PASS", "97.5", "95.0", "105.0", "ANA-202", "TM-POT-v4.0", ts, "10000", "LIMS", ts))
    
   
    erp_rows.append((f"ERP-RAW-{i}", batch_id, "10000", "95.2", "10500", "SAP_ERP", ts))
    
    
    qa_rows.append((f"QA-EVT-{i}", batch_id, "APPROVE", "QA-USER-4421", ts, f"SHA256:{i}", "QA_SYSTEM", ts))


iot_cols = ["sensor_reading_id", "batch_id", "device_id", "reading_timestamp", "parameter_name", "parameter_value", "unit_of_measure", "calibration_cert_id", "ingestion_timestamp"]
lims_cols = ["raw_lims_id", "batch_id", "sample_id", "test_name", "raw_test_result", "raw_result_value", "spec_min", "spec_max", "analyst_id", "test_method_version", "test_completed_ts", "raw_vial_count", "source_system", "ingestion_timestamp"]
erp_cols = ["erp_raw_id", "batch_id", "raw_vial_count", "raw_yield_pct", "planned_quantity", "source_system", "ingestion_timestamp"]
qa_cols = ["qa_event_id", "batch_id", "event_type", "approver_id", "approval_timestamp", "esignature_hash", "source_system", "ingestion_timestamp"]


spark.createDataFrame(iot_rows, iot_cols).write.format("csv").option("header", "true").mode("overwrite").save(f"{volume_path}/iot_readings_initial.csv")
spark.createDataFrame(lims_rows, lims_cols).write.format("csv").option("header", "true").mode("overwrite").save(f"{volume_path}/lims_results_initial.csv")
spark.createDataFrame(erp_rows, erp_cols).write.format("csv").option("header", "true").mode("overwrite").save(f"{volume_path}/erp_feed_initial.csv")
spark.createDataFrame(qa_rows, qa_cols).write.format("csv").option("header", "true").mode("overwrite").save(f"{volume_path}/qa_approvals_initial.csv")

print("Files generated with CORRECT schemas!")

# COMMAND ----------

from pyspark.sql.functions import col
from pyspark.sql.types import DecimalType


ref_data = [
    ('ONCO-INJ-2025-A', 96.5000, 1.2000, 100.1000, 92.9000, 245, '2025-01-31'),
    ('CARDIO-TAB-2025-B', 97.2000, 0.9000, 99.9000, 94.5000, 310, '2025-01-31'),
    ('NEURO-CAP-2025-C', 95.8000, 1.5000, 100.3000, 91.3000, 180, '2025-01-31')
]


ref_cols = [
    "product_code", 
    "mean_yield_pct", 
    "stddev_yield_pct", 
    "ucl_yield_pct", 
    "lcl_yield_pct", 
    "sample_count", 
    "baseline_period_end"
]


df_ref = spark.createDataFrame(ref_data, ref_cols) \
    .withColumn("mean_yield_pct", col("mean_yield_pct").cast(DecimalType(8,4))) \
    .withColumn("stddev_yield_pct", col("stddev_yield_pct").cast(DecimalType(8,4))) \
    .withColumn("ucl_yield_pct", col("ucl_yield_pct").cast(DecimalType(8,4))) \
    .withColumn("lcl_yield_pct", col("lcl_yield_pct").cast(DecimalType(8,4))) \
    .withColumn("baseline_period_end", col("baseline_period_end").cast("date"))


(df_ref.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("`eagleeye-uc`.pharma_ref.batch_yield_baselines"))

print("Reference table updated successfully with matching schema.")

# COMMAND ----------

catalog = "eagleeye-uc"
volume_path = f"/Volumes/{catalog}/pharma_bronze/raw_data"

rej_data = [
    ('REJ-78452-001', 'BATCH_78452', 'VISUAL_INSPECTION', 420, '2025-02-25 12:00:00', 'QC-INSP-2201', '2025-02-25 12:00:01')
]


rej_cols = ["reject_record_id", "batch_id", "reject_category", "secondary_reject_count", "rejection_timestamp", "inspector_id", "ingestion_timestamp"]

spark.createDataFrame(rej_data, rej_cols).write.format("csv") \
    .option("header", "true").mode("overwrite") \
    .save(f"{volume_path}/rejected_lots_initial.csv")

print("Rejected lots file updated with correct column names!")

# COMMAND ----------


spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.pharma_bronze.checkpoints")

print("Checkpoints volume created. ")

# COMMAND ----------

catalog = "eagleeye-uc"
volume_path = f"/Volumes/{catalog}/pharma_bronze/raw_data"
batch_id = "BATCH_78456"
ts = "2026-03-10 16:00:00" # Simulating a new batch arriving today

# 1. New MES Data
mes_cols = ["batch_id", "product_code", "product_name", "facility_code", "distribution_region", "batch_start_ts", "batch_end_ts", "planned_quantity", "actual_quantity", "rejected_quantity", "ingestion_timestamp"]
mes_data = [(batch_id, "ONCO-INJ-2025-A", "Oncology Sterile Injectable", "PLANT-EU-07", "EU+US", "2026-03-10 08:00:00", ts, 10000, 9950, 50, ts)]

# 2. New IoT Data
iot_cols = ["sensor_reading_id", "batch_id", "device_id", "reading_timestamp", "parameter_name", "parameter_value", "unit_of_measure", "calibration_cert_id", "ingestion_timestamp"]
iot_data = [
    (f"SR-78456-T", batch_id, "TEMP-SENSOR-01", ts, "temperature", 4.2, "Celsius", "CAL-001", ts),
    (f"SR-78456-P", batch_id, "PRES-SENSOR-01", ts, "pressure", 1.1, "bar", "CAL-002", ts),
    (f"SR-78456-H", batch_id, "PH-SENSOR-01", ts, "pH", 7.0, "pH", "CAL-003", ts),
    (f"SR-78456-F", batch_id, "FLOW-SENSOR-01", ts, "flow_rate", 2.1, "L/min", "CAL-004", ts)
]

# 3. New LIMS Data
lims_cols = ["raw_lims_id", "batch_id", "sample_id", "test_name", "raw_test_result", "raw_result_value", "spec_min", "spec_max", "analyst_id", "test_method_version", "test_completed_ts", "raw_vial_count", "source_system", "ingestion_timestamp"]
lims_data = [
    (f"LIMS-78456-S", batch_id, f"SMP-78456-01", "sterility", "PASS", None, None, None, "ANA-201", "TM-STER-v3.1", ts, "9900", "LIMS", ts),
    (f"LIMS-78456-P", batch_id, f"SMP-78456-02", "potency", "PASS", "98.0", "95.0", "105.0", "ANA-202", "TM-POT-v4.0", ts, "9900", "LIMS", ts)
]

# 4. New ERP & QA Data
erp_cols = ["erp_raw_id", "batch_id", "raw_vial_count", "raw_yield_pct", "planned_quantity", "source_system", "ingestion_timestamp"]
erp_data = [(f"ERP-RAW-78456", batch_id, "9900", "99.0", "10000", "SAP_ERP", ts)]

qa_cols = ["qa_event_id", "batch_id", "event_type", "approver_id", "approval_timestamp", "esignature_hash", "source_system", "ingestion_timestamp"]
qa_data = [(f"QA-EVT-78456", batch_id, "APPROVE", "QA-USER-4421", ts, f"SHA256:newhash", "QA_SYSTEM", ts)]

# Write the NEW files to the Volume
spark.createDataFrame(mes_data, mes_cols).write.format("csv").option("header", "true").mode("overwrite").save(f"{volume_path}/mes_batches_78456.csv")
spark.createDataFrame(iot_data, iot_cols).write.format("csv").option("header", "true").mode("overwrite").save(f"{volume_path}/iot_readings_78456.csv")
spark.createDataFrame(lims_data, lims_cols).write.format("csv").option("header", "true").mode("overwrite").save(f"{volume_path}/lims_results_78456.csv")
spark.createDataFrame(erp_data, erp_cols).write.format("csv").option("header", "true").mode("overwrite").save(f"{volume_path}/erp_feed_78456.csv")
spark.createDataFrame(qa_data, qa_cols).write.format("csv").option("header", "true").mode("overwrite").save(f"{volume_path}/qa_approvals_78456.csv")

print("New batch files dropped into the Volume!")