from pyspark.sql import functions as F
from quality.rules import checking_empty_data
from error.error_handler import append_error

def checking_valid_path(df):
    path_char = r"(?:[^%\s/]|%[0-9a-fA-F]{2})"

    plain_path_pattern = rf"^\A/(?:{path_char}*(?:/{path_char}*)*)?\z"

    encoded_path_pattern = r"%2[fF](?:[^%\s]|%[0-9a-fA-F]{2})*"

    path_pattern = rf"(?i)\A(?:{plain_path_pattern}|{encoded_path_pattern})\z"
    path_value = F.trim(F.col("path"))

    path_missing = checking_empty_data("path")

    local_file_path = path_value.rlike(
        r"(?i)^/?[a-z]:[/\\]"
    )

    valid_path_format = F.coalesce(
        path_value.rlike(path_pattern),
        F.lit(False)
    )

    path_invalid = (
        ~path_missing &
        ~local_file_path &
        ~valid_path_format
    )
    condition_errors = F.filter(
        F.array(
            F.when(
                path_missing,
                F.lit("path_missing")
            ) 
            .when(
                path_invalid,
                F.lit("path_invalid_format")
            )
        ),
        lambda x: x.isNotNull()
    )

    return append_error(df, condition_errors)