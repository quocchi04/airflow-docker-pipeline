import os
import pandas as pd
from loguru import logger
from typing import Optional
from sqlalchemy import URL, create_engine, text
from dateutil import parser
from datetime import date, datetime, timedelta
from scripts.utils.date_utils import refresh_time_format, business_date_format
import numpy as np

VN_TZ = "Asia/Ho_Chi_Minh"

def transform_business_date(date_input) -> Optional[date]:
    if not date_input:
        return None
    if isinstance(date_input, (date, datetime)):
        return date_input.date() if isinstance(date_input, datetime) else date_input
    try:
        parsed_date = parser.parse(date_input)
        return parsed_date.date()
    except ValueError:
        logger.error(f"Invalid date format: {date_input}")
        return None
    
def table_is_empty(conn, schema, table):
    query = text(f'SELECT NOT EXISTS (SELECT 1 FROM "{schema}"."{table}")')
    return bool(conn.execute(query).scalar())

def check_if_table_exists(conn, schema: str, table: str) -> bool:
    query = text("""
        SELECT EXISTS (
            SELECT 1 FROM information_schema.tables
            WHERE table_schema = :schema
            AND table_name = :table
        )
        """)
    result = conn.execute(query, {"schema": schema, "table": table}).scalar()
    return bool(result)

# -------Kết nối tới dwh---------------------    
def establish_wh_connection():
    wh_host = os.getenv("DWH_HOST")
    wh_port = os.getenv("DWH_PORT")
    wh_user = os.getenv("DWH_USER")
    wh_password = os.getenv("DWH_PASSWORD")
    wh_db = os.getenv("DWH_DB")
    try:
        engine_wh = create_engine(
            f"postgresql+psycopg2://{wh_user}:{wh_password}@{wh_host}:{wh_port}/{wh_db}",
                        connect_args={"options": f"-c timezone={VN_TZ}"},

        )
        logger.info(f"Established Data Warehouse connection - Database: {wh_db}")
        return engine_wh
    except Exception as e:
        error_msg = f"Failed to establish Data Warehouse connection - Database: {wh_db}. Error: {e}"
        logger.error(error_msg)
        raise Exception(error_msg)

def add_metadata(
    data: pd.DataFrame, 
    src_schema: str,
    src_name: str=None,
    business_date: Optional[date]=None,
    business_date_column: Optional[str]=None,
    business_flag = True
    ) -> pd.DataFrame:
    
    data["w_refresh_time"] = refresh_time_format(datetime.now("UTC"))
    if business_flag:
        if business_date is None:
            data["w_business_date"] = business_date_format(business_date)
        if business_date_column is not None:
            data["w_business_date"] = data[business_date_column].apply(transform_business_date)    
        data["w_business_date"] = pd.to_datetime(
            data["w_business_date"], errors="coerce"
        ).dt.date
        
    src = ""
    src += src_schema if src_schema else ""
    src += "." + src_name if src_name else ""
    data["w_src_name"] = src 
    
    data["w_refresh_time"] = pd.to_datetime(data["w_refresh_time"], errors="coerce")
    return data

def drop_table(conn, schema: str, table: str):
    conn.execute(text(f'DROP TABLE IF EXISTS {schema}."{table}" CASCADE'))
    logger.info(f"Dropped table {table}")

def truncate_table(conn, schema: str, table: str):
    logger.info(f'TRUNCATE TABLE {schema}.{table}')
    #Thực thi query
    conn.execute(text(f'TRUNCATE TABLE {schema}.{table}')) 
    logger.info(f"Truncated table {table}")
    
def get_existing_columns(conn, schema, table):
    query = f"""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = '{schema}'
         AND table_name = '{table}'
        ORDER BY ordinal_position;
    """
    existing_cols_raw = conn.execute(text(query)).fetchall()
    existing_col = [col[0] for col in existing_cols_raw] 
    return existing_col