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

path = "hdfs://analytics-adtech-2/Data/Logging/AdTrackingLinks/2026-10-15"
df = spark.read.parquet(path)
domain_stats = (
	df.groupBy("domain")
	.count()
	.orderBy(F.col("count").desc())
)
df_stats = domain_stats.count()
print(df_stats)

