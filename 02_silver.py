from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, when, to_date, lit
from pyspark.sql.types import StringType

ROOT = Path(__file__).resolve().parents[1]
BRONZE = ROOT / "data" / "bronze"
SILVER = ROOT / "data" / "silver"
SILVER.mkdir(parents=True, exist_ok=True)

spark = (SparkSession.builder
         .appName("Healthcare-Silver")
         .master("local[*]")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

DATE_COLUMNS = {
    "patients.csv": ["Date_of_Registration", "Date_of_First_Consultation", "Date_of_Latest_Consultation"],
    "appointments.csv": ["Date_of_Consultation"],
    "lab_reports.csv": ["Test_Date"],
    "prescriptions.csv": ["Issued_Date"],
    "surgeries.csv": ["Surgery_Date"],
}
# Sentinel date is explicit and documented; it means "unknown", not an actual event date.
DATE_FORMATS = ["yyyy-MM-dd", "M/d/yyyy", "MM/dd/yyyy", "dd-MM-yyyy", "d-M-yyyy"]

def standardize(name):
    return (name.strip().replace(" ", "_").replace(".", "")
            .replace("-", "_").replace("(", "").replace(")", "")
            .replace("/", "_").replace("__", "_"))

try:
    for csv_path in sorted(BRONZE.glob("*.csv")):
        df = spark.read.option("header", True).option("inferSchema", True).option("multiLine", True).csv(str(csv_path))
        for old in list(df.columns):
            new = standardize(old)
            if new != old:
                df = df.withColumnRenamed(old, new)

        # Trim strings and convert blank strings to null before imputation.
        for name, dtype in df.dtypes:
            if dtype == "string":
                df = df.withColumn(name, when(trim(col(name)) == "", lit(None)).otherwise(trim(col(name))))

        # Date columns: try common source formats, then use sentinel date for missing/unparseable values.
        for name in DATE_COLUMNS.get(csv_path.name, []):
            if name in df.columns:
                parsed = None
                for fmt in DATE_FORMATS:
                    candidate = to_date(col(name).cast("string"), fmt)
                    parsed = candidate if parsed is None else when(parsed.isNotNull(), parsed).otherwise(candidate)
                df = df.withColumn(name, when(parsed.isNull(), lit("1900-01-01").cast("date")).otherwise(parsed))

        # Categorical missing values are made explicit. Do not blindly replace numeric nulls with zero.
        for name, dtype in df.dtypes:
            if dtype == "string" and name.lower() not in {"patient_id", "doctor_id", "branch_id", "case_id", "report_id", "claim_id", "bill_id"}:
                df = df.withColumn(name, when(col(name).isNull(), lit("Unknown")).otherwise(col(name)))

        before = df.count()
        df = df.dropDuplicates()
        after = df.count()
        target = SILVER / csv_path.stem
        df.write.mode("overwrite").parquet(str(target))
        print(f"{csv_path.name}: rows_before_dedup={before}, rows_after_dedup={after}, duplicates_removed={before-after}")
finally:
    spark.stop()
