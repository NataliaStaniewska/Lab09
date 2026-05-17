import os

os.environ["JAVA_HOME"] = "/opt/homebrew/opt/openjdk@17"
os.environ["PATH"] = os.environ["JAVA_HOME"] + "/bin:" + os.environ["PATH"]

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("WalmartRDDExample") \
    .getOrCreate()

sc = spark.sparkContext

# wczytanie pliku
rdd = sc.textFile("Walmart_Sales.csv")

# pobranie nagłówków
header = rdd.first()

# usunięcie z danych nagłówków
data_rdd = rdd.filter(lambda row: row != header)

print("Nagłówki:")
print(header)

print("\nPierwsze 5 wierszy danych:")
for row in data_rdd.take(5):
    print(row)

#Wyświetlenie liczby wierszy
row_count = data_rdd.count()
print(f"\nLiczba wierszy: {row_count}")

# Parsowanie wierszy
parsed_rdd = data_rdd.map(lambda row: row.split(","))

# Suma sprzedaży Weekly_Sales
total_sales = parsed_rdd \
    .map(lambda row: float(row[2])) \
    .reduce(lambda a, b: a + b)

print(f"\nSuma sprzedaży Weekly_Sales: {round(total_sales, 2)}")

# sprzedaż powyżej 1 500 000
high_sales_rdd = parsed_rdd.filter(lambda row: float(row[2]) > 1500000)

print("\nPierwsze 5 rekordów ze sprzedażą powyżej 1 500 000:")
for row in high_sales_rdd.take(5):
    print(row)

# Liczba rekordów ze sprzedażą powyżej 1 500 000
high_sales_count = high_sales_rdd.count()
print(f"\nLiczba rekordów ze sprzedażą powyżej 1 500 000: {high_sales_count}")

# Suma sprzedaży według sklepu
sales_by_store = parsed_rdd \
    .map(lambda row: (row[0], float(row[2]))) \
    .reduceByKey(lambda a, b: a + b)

print("\nSuma sprzedaży według sklepu - pierwsze 10 wyników:")
for store, sales in sales_by_store.take(10):
    print(f"Sklep {store}: {round(sales, 2)}")

# zebranie wyników do listy
sales_by_store_list = sales_by_store.collect()

print("\nWyniki sales_by_store zebrane przez collect - pierwsze 5 elementów:")
for store, sales in sales_by_store_list[:5]:
    print(f"Sklep {store}: {round(sales, 2)}")
spark.stop()