from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from IPython.display import display 
spark = (
    SparkSession
    .builder
    .appName("Testing")
    .master("local[*]")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)

path = "/home/anhnq/projects/ETL pipeline log/errors/error=full_path_invalid_format"

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .option("recursiveFileLookup", "true")
    .parquet(path)
)
view_df = (
    df
    .limit(200)
    .toPandas()
)

display(view_df)
