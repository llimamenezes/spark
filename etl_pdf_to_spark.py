import json
import tabula
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date

# Path to your exported JSON file from Tabula
template_path = "C:\\DESENVOLVIMENTO\\Spark\\vacancias_2025_Setembro.tabula-template.json"
pdf_path = "C:\\DESENVOLVIMENTO\\Spark\\vacancias_2025_Setembro.pdf"

# === 1️⃣ Create Spark session ===
spark = SparkSession.builder \
    .appName("PDF_ETL_Postgres") \
    .master("local[*]") \
    .getOrCreate()


# Load JSON from file
with open(template_path, "r", encoding="utf-8") as f:
    data = json.load(f)

# Extract [y1, x1, y2, x2] for each area
areas = [[item["y1"], item["x1"], item["y2"], item["x2"]] for item in data]

# === 3️⃣ Extract all pages using Tabula ===
dfs = []
for i, area in enumerate(areas):
    page = i + 1
    print(f"📄 Extracting page {page}...")
    tables = tabula.read_pdf(pdf_path, pages=page, area=area, multiple_tables=False)
    if not tables:
        continue

    df_page = tables[0]

    # If first page → store header columns
    if page == 1:
        columns = df_page.columns.tolist()
    else:
        # If not first page → apply same headers
        df_page.columns = columns

    # Optional: remove header rows accidentally repeated on new pages
    df_page = df_page[df_page[columns[0]] != columns[0]]

    df_page["page"] = page
    dfs.append(df_page)

# Merge all PDF pages into one Pandas DataFrame
pdf_df = pd.concat(dfs, ignore_index=True)
print("✅ Data extracted from PDF:")
#print(pdf_df.head())

# === 4️⃣ Convert to Spark DataFrame ===
spark_df = spark.createDataFrame(pdf_df)
df2 = spark_df.withColumn("Data de Publicação", to_date(col("Data de Publicação"), "dd/MM/yyyy"))
df2.printSchema()
df2.filter((col("Data de Publicação") >= "2023-01-01") & (col("Cargo Efetivo").ilike("%desenv%"))).show()


