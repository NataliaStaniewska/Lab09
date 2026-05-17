
import os

os.environ["JAVA_HOME"] = "/opt/homebrew/opt/openjdk@17"
os.environ["PATH"] = os.environ["JAVA_HOME"] + "/bin:" + os.environ["PATH"]
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, avg, round as spark_round

spark = SparkSession.builder \
    .appName("WalmartSalesAnalysis") \
    .getOrCreate()

df = spark.read.csv(
    "Walmart_Sales.csv",
    header=True,
    inferSchema=True
)

#wyświetlenie pierwszych rekordów
print("Pierwsze rekordy:")
df.show(5)

# schemat danych
print("Schemat danych:")
df.printSchema()

# wybrane kolumny
print("Wybrane kolumny:")
df.select("Store", "Date", "Weekly_Sales", "Holiday_Flag").show(5)

# Filtrowanie
print("Sprzedaż powyżej 1 500 000:")
df.filter(col("Weekly_Sales") > 1500000).show(5)

# Grupowanie
print("Suma i średnia sprzedaż według sklepu:")
sales_by_store = df.groupBy("Store").agg(
    spark_round(spark_sum("Weekly_Sales"), 2).alias("Total_Sales"),
    spark_round(avg("Weekly_Sales"), 2).alias("Avg_Weekly_Sales")
)

sales_by_store.orderBy(col("Total_Sales").desc()).show(10)

# grupowanie według tego, czy tydzień był świąteczny
print("Średnia sprzedaż w tygodniach zwykłych i świątecznych:")
df.groupBy("Holiday_Flag").agg(
    spark_round(avg("Weekly_Sales"), 2).alias("Avg_Weekly_Sales")
).orderBy("Holiday_Flag").show()


# Zapis do CSV
sales_by_store.coalesce(1).write.mode("overwrite").option("header", True).csv("output/sales_by_store_csv")

# Zapis do Parquet
sales_by_store.write.mode("overwrite").parquet("output/sales_by_store_parquet")

spark.stop()