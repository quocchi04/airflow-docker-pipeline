from datetime import date, datetime

def refresh_time_format(dt: datetime):
    return dt.strftime("%Y-%m-%d %H:%M:%S")

def business_date_format(dt: date):
    return dt.strftime("%Y-%m-%d %H:%M:%S")
