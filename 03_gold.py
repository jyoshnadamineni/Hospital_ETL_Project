from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as spark_sum, avg, round as spark_round, to_date, date_format

ROOT = Path(__file__).resolve().parents[1]
SILVER = ROOT / "data" / "silver"
GOLD = ROOT / "output" / "gold"
GOLD.mkdir(parents=True, exist_ok=True)

spark = (SparkSession.builder.appName("Healthcare-Gold").master("local[*]")
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

def load(name):
    path = SILVER / name
    if not path.exists():
        raise FileNotFoundError(f"Missing Silver dataset: {path}. Run 01_bronze.py and 02_silver.py first.")
    return spark.read.parquet(str(path))

try:
    appt = load("appointments")
    billing = load("billing")
    branches = load("branches")
    doctors = load("doctors")
    patients = load("patients")
    surgeries = load("surgeries")
    labs = load("lab_reports")
    rx = load("prescriptions")

    # Gold aggregate: appointment volume by branch.
    if {"Branch_ID"}.issubset(appt.columns):
        appt.groupBy("Branch_ID").agg(count("*").alias("appointment_count")) \
            .orderBy(col("appointment_count").desc()).write.mode("overwrite").option("header", True).csv(str(GOLD / "appointments_by_branch"))

    # Gold aggregate: billing totals by branch and claim status.
    if {"Branch_ID", "Total_Bill", "Out_of_Pocket_Expenses"}.issubset(billing.columns):
        billing.groupBy("Branch_ID").agg(
            count("*").alias("billing_records"),
            spark_round(spark_sum(col("Total_Bill")), 2).alias("total_billed"),
            spark_round(spark_sum(col("Out_of_Pocket_Expenses")), 2).alias("total_out_of_pocket")
        ).orderBy(col("total_billed").desc()).write.mode("overwrite").option("header", True).csv(str(GOLD / "revenue_by_branch"))

    # Gold aggregate: top diagnoses.
    if "Diagnosis" in appt.columns:
        appt.groupBy("Diagnosis").count().orderBy(col("count").desc()) \
            .write.mode("overwrite").option("header", True).csv(str(GOLD / "common_diagnoses"))

    # Gold aggregate: doctor appointment counts.
    doctor_key = "Consulted_Doctor_ID" if "Consulted_Doctor_ID" in appt.columns else None
    if doctor_key:
        appt.groupBy(doctor_key).count().orderBy(col("count").desc()) \
            .write.mode("overwrite").option("header", True).csv(str(GOLD / "doctor_appointment_counts"))

    # Gold aggregate: surgery outcome distribution.
    if "Surgery_Outcome" in surgeries.columns:
        surgeries.groupBy("Surgery_Outcome").count() \
            .write.mode("overwrite").option("header", True).csv(str(GOLD / "surgery_outcomes"))

    # Save curated Silver tables as Gold-ready parquet copies for warehouse loading.
    for name in ["patients", "doctors", "branches", "appointments", "billing", "surgeries", "prescriptions", "lab_reports"]:
        load(name).write.mode("overwrite").parquet(str(GOLD / f"curated_{name}"))

    print(f"Gold outputs written to {GOLD}")
finally:
    spark.stop()
