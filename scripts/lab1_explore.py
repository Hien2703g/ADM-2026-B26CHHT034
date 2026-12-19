from common import ROOT, spark_session

spark = spark_session("Lab1-BikeSharing-Exploration")
try:
    df = spark.read.csv(
        str(ROOT / "data/raw/hour.csv"),
        header=True,
        inferSchema=True,
    )
    df.printSchema()
    df.show(10, truncate=False)
    print("Number of rows:", df.count())
    print("Number of columns:", len(df.columns))
    df.select("temp", "hum", "windspeed", "cnt").describe().show()
finally:
    spark.stop()