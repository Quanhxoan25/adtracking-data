import os 
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
import base64
import json

custom_tmp_dir = "/home/anhnq/spark_snappy_tmp"

os.environ["HADOOP_CONF_DIR"] = "/opt/softs/yarn-conf/"
os.environ["SPARK_LOCAL_HOSTNAME"] = "172.18.5.77"
os.environ["SPARK_HOME"] = "/opt/softs/spark"
os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-8-openjdk-amd64"
os.environ["PYSPARK_PYTHON"] = "./environment/bin/python"
spark = (
        SparkSession.builder.master("yarn").appName("ListAllHDFSPaths")
                .config("spark.submit.deployMode", "client")
                .config("spark.archives",  "/data/envs/pyspark_conda_env.tar.gz#environment")
                .config('spark.yarn.queue','datacollection')
                .config("spark.executor.memory", "4G")
                .config("spark.driver.cores", "4")
                .config("spark.driver.memory", "4G")
                .config("spark.io.compression.codec", "lz4")
                .config("spark.shuffle.mapStatus.compression.codec", "lz4")
                .getOrCreate()
)
spark.conf.set("spark.sql.debug.maxToStringFields", "1000")

path = "hdfs://analytics-adtech-2/Data/Logging/AdTrackingLinks/2026-10-17"

df = spark.read.parquet(path)
#Bo nhung ban ghi trong cot toi nghi la khong duoc NULL
required_cols =  ["dt", "cookietime", "guid"]
df_clean = df.dropna(subset=required_cols)

#Decode base64
def decoding(value):
        if value == None or value == "":
                return None
        if value == "-1":
                return "Error"
        try:
                return base64.b64decode(value, validate=True).decode("utf-8")
        except Exception as e:
                return None

#Decode "extra" column and create "extra_decode" column
def decode_extra(df):
        decode_udf = F.udf(decoding, StringType())
        return df.withColumn("extra_decode", decode_udf(F.col("extra")))

df_decode = decode_extra(df_clean)
'''
def category_partition(value):
	try: 
		obj = json.loads(value)
		if obj is None or obj == "":
		        category = "json_null"
		elif isinstance(obj, dict):
			category = "object"
		elif isinstance(obj, str): 
			if (obj == "Error"):
				category = "error"
			else: 
				category = "string"
		else: 
			category = "unknown"
	except Exception as e:
		category = "invalid_json"
	return category

def extra_category_decode(df):
	category_udf = F.udf(category_partition, StringType())
	return  df.withColumn("extra_category", category_udf(F.col("extra_decode")))

df_partition = extra_category_decode(df_decode)
df_partition.show(10)

df_decode.printSchema()
'''
df_schema_fixed =  (
	df_decode
	.withColumn("dt", F.col("dt").cast("timestamp"))
	.withColumn("cookietime", F.col("cookietime").cast("timestamp"))
	.withColumn("guid", F.col("guid").cast("bigint"))
	.withColumn("clickOrView", F.col("clickOrView").cast("int"))
)

domain_stats = (
	df_schema_fixed.groupBy("domain")
	.count()
	.orderBy(F.col("count").desc())
)
total = df.count()
domain_stats = domain_stats.withColumn("percentage", F.round(F.count("count") / total * 100, 2))
domain_stats.show()

