from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType
import ipaddress

def checking_empty_data(col):
    return F.col(col).isNull() | (F.trim(F.col(col)) == "")

def checking_sentinel_value(col, value="-1"):
    return F.trim(F.col(col)) == value





