from datetime import date
from sqlalchemy import MetaData, Table, extract, func, select
from scripts.utils.db_utils import establish_wh_connection

def check_coin_hourly_coverage(collected_date, dest_schema, dest_table):
    partition_date = date.fromisoformat(collected_date)
    engine = establish_wh_connection()
    
    try:
        with engine.begin() as conn:
            target = Table(
                dest_table,
                MetaData(),
                schema=dest_schema,
                autoload_with=conn
            )
            # Chuyển về UTC trước khi lấy ngày và giờ
            snapshot_ts_utc = func.timezone('UTC', target.c.snapshot_ts)
            query = (
                select(extract('hour', snapshot_ts_utc))
                .where(
                    target.c.collected_date == partition_date,
                    func.date(snapshot_ts_utc) == partition_date
                )
                .distinct()
            )
            present_hours = {
                int(hour)
                for hour in conn.execute(query).scalars()
            }
    
    finally:
        engine.dispose()
        
    expected_hours = set(range(24))
    missing_hours = sorted(expected_hours - present_hours)
    
    return {
        "collected_date": collected_date,
        "timezone": "UTC",
        "expected_hours": 24,
        "loaded_hours": len(present_hours),
        "present_hours": sorted(present_hours),
        "missing_hours": missing_hours,
    }                                                                                                       