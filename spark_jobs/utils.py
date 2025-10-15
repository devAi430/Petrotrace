import os

def s3_paths(prefix: str):
    # prefix is usually 's3a://'
    raw = f"{prefix}og-raw/telemetry/date={{date}}/"
    curated = f"{prefix}og-curated/telemetry/date={{date}}/"
    anomalies = f"{prefix}og-anomalies/events/date={{date}}/"
    return raw, curated, anomalies

def snowflake_options():
    if os.getenv("SNOWFLAKE_ENABLED", "false").lower() != "true":
        return None
    return {
        "sfURL": f"{os.environ['SNOWFLAKE_ACCOUNT']}.snowflakecomputing.com",
        "sfUser": os.environ["SNOWFLAKE_USER"],
        "sfPassword": os.environ["SNOWFLAKE_PASSWORD"],
        "sfWarehouse": os.environ["SNOWFLAKE_WAREHOUSE"],
        "sfDatabase": os.getenv("SNOWFLAKE_DATABASE", "TELEMETRY"),
        "sfSchema": os.getenv("SNOWFLAKE_SCHEMA", "PUBLIC"),
        "sfRole": os.getenv("SNOWFLAKE_ROLE", ""),
    }
