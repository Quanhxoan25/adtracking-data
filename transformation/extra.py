from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StringType, StructType

def decoding(df):
    return df.withColumn(
        "extra_decode",
        F.when(
            F.col("extra_status") == "ENCODE",
            F.decode(
                F.unbase64(F.col("extra")),
                "UTF-8"
            )
        ).otherwise(
            F.lit(None).cast("string")
        )
    )
    
def extra_classify(df):
    object_schema = StructType([
        StructField("__json_probe_field__", StringType(), True)
    ])

    string_pattern = (
        r'^"(?:[^"\\\x00-\x1F]|\\(?:["\\/bfnrt]|u[0-9a-fA-F]{4}))*"$'
    )
    number_pattern = (
        r'^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$'
    )

    return df.withColumn(
        "extra_category", 
        
        F.when(
            F.col("extra_decode").isNull(),
            None
        )
        .when(
            F.trim(F.col("extra_decode")) == "",
            "DECODED_EMPTY"
        ).when(
            F.trim(F.col("extra_decode")) == '""',
            "EMPTY_STRING"
        ).when(
            F.trim(F.col("extra_decode")) == "null",
            "JSON_NULL"
        ).when(
            F.trim(F.col("extra_decode")).startswith("{") &
            (
                F.from_json(
                    F.trim(F.col("extra_decode")), 
                    object_schema
                ).isNotNull()
            ) &
            (F.trim(F.col("extra_decode")).endswith("}")), 
            "OBJECT"
        ).when(
            F.trim(F.col("extra_decode")).startswith("[") &
            (F.trim(F.col("extra_decode")).endswith("]")),
            "ARRAY"
        ).when(
            F.trim(F.col("extra_decode")).rlike(string_pattern),
            "STRING"
        ).when(
            F.trim(F.col("extra_decode")).rlike(number_pattern),
            "NUMBER"
        ).when(
            F.trim(F.col("extra_decode")).isin("true", "false"),
            "BOOLEAN"
        ).otherwise("INVALID_JSON")
    )
    '''
    if value is None:
            return None
    value - value.strip()
    if value == "":
        return "DECODED_EMPTY"
	try: 
		obj = json.loads(value)
		if obj is None:
		    return "JSON_NULL"
		elif isinstance(obj, dict):
			return  "OBJECT"
        elif isinstance(obj, list):
            return "ARRAY"
        elif isinstance(obj, (int, float)):
            return "NUMBER"
        elif isinstance(obj, bool):
            return "BOOLEAN"
		elif isinstance(obj, str): 
			if (obj == '""'):
				return "EMPTY_STRING"
			else: 
				return "STRING"
		else: 
			return "unknown"
	except (ValueError, TypeError) as e:
		category = "INVALID_JSON"
	return category
    '''