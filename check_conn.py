import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
import base64
import json 

custom_tmp_dir = "/home/anhnq/spark_snappy_tmp"
os.makedirs(custom_tmp_dir, exist_ok=True)

os.environ["HADOOP_CONF_DIR"] = "/opt/softs/yarn-conf/"
os.environ["SPARK_LOCAL_HOSTNAME"] = "172.18.5.77"
os.environ["SPARK_HOME"] = "/opt/softs/spark"
os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-8-openjdk-amd64"
os.environ['PYSPARK_PYTHON'] = "./environment/bin/python"
spark = (
	SparkSession.builder.master("local[*]").appName("ListAllHDFSPaths")
		#.config("spark.submit.deployMode", "client")
		.config("spark.driver.extraJavaOptions", f"-Dorg.xerial.snappy.tempdir={custom_tmp_dir}")
		.config("spark.executor.extraJavaOptions", f"-Dorg.xerial.snappy.tempdir={custom_tmp_dir}")
		.config("spark.sql.parquet.enableVectorizedReader", "false")
		.getOrCreate()
)
spark.conf.set("spark.sql.debug.maxToStringFields", "1000")

root = "hdfs://analytics-adtech-2/Data/Logging/AdTrackingLinks/2026-10-17/part-00001-7ea4e42d-24b0-4239-a2fd-35437a653407-c000.snappy.parquet"

df = spark.read.parquet(root)

def decoding(value):
	if value == None or value == "":
		return None
	if value == "-1":
		return "Error"

	try:
		return base64.b64decode(value, validate=True).decode("utf-8")
	except Exception as e:
		return None

def decode_extra(df):
	decode_udf = F.udf(decoding, StringType())
	return df.withColumn("extra_decode", decode_udf(F.col("extra")))

df_decode = decode_extra(df)
df_decode.show(10, truncate=False)

'''
def class_partition(rows):
	for row in rows: 
		value = row["extra_decode"]

		if value == "-1 ":
			yield("ERROR", 1) 
			continue
		try:
			obj = json.loads(value)
			if isinstance(obj, dict):
				category = "JSON-OBJECT"
			elif isinstance(obj, list):
				category = "JSON-ARRAY"
			else: 
				category = "JSON-SCALAR"
		except (ValueError, TypeError):
			print(row)
			category = "PLAIN-STRING OR INVALID JSON"
		yield(category, 1)

category_counts = (
	df_limit.select("extra_decode")
		.rdd
		.mapPartitions(class_partition)
		.reduceByKey(lambda a, b: a + b)
)
for category, count in category_counts.collect():
	print(category, count)

rows = (
	df_limit.select("extra_decode")
	.where(F.col("extra_decode").isNotNull())
	.limit(1000)
	.collect()
)

unique_key = set()
for row in rows:
	try: 
		obj = json.loads(row["extra_decode"])
		if isinstance(obj, dict):
			key = tuple(obj.keys())
			unique_key.add(key)
	except Exception as e:
		print(row + e)
		continue
for key in unique_key:
	print(list(key))
df_checking_null = df.agg(
	F.count("*").alias("total_record"),
	F.sum(
		F.when(F.col("cookietime").isNull(), 1)
			.when(F.trim(F.col("cookietime")) == "", 1)
			.otherwise(0)	
	).alias("total_null_dt"),
	F.sum(
		F.when(F.col("ipChain").isNull(), 1)
			.when(F.trim(F.col("ipChain")) == "", 1)
			.otherwise(0)
	).alias("total_null_cookieTime")
)
result = df_checking_null.first()
df_result = [
	result["total_record"] or 0, 
	result["total_null_dt"] or 0, 
	result["total_null_cookieTime"] or 0
]

print(df_result)
'''
