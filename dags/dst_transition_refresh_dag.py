from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook


DAG_ID = "dst_transition_refresh"
DST_TIMEZONE = os.getenv("DST_TIMEZONE", "America/New_York")
POSTGRES_CONN_ID = os.getenv("DST_POSTGRES_CONN_ID", "postgres_default")
START_TABLE = os.getenv("DST_START_TABLE", "public.dst_start")
END_TABLE = os.getenv("DST_END_TABLE", "public.dst_end")
ROW_ID = int(os.getenv("DST_ROW_ID", "1"))


def _month_bounds_utc(year: int, month: int) -> tuple[datetime, datetime]:
    start = datetime(year, month, 1, tzinfo=UTC)
    if month == 12:
        end = datetime(year + 1, 1, 1, tzinfo=UTC)
    else:
        end = datetime(year, month + 1, 1, tzinfo=UTC)
    return start, end


def _find_transition_utc(year: int, month: int, timezone_name: str) -> datetime:
    tz = ZoneInfo(timezone_name)
    start_utc, end_utc = _month_bounds_utc(year, month)

    cursor = start_utc
    previous_offset = cursor.astimezone(tz).utcoffset()
    hourly_step = timedelta(hours=1)

    while cursor < end_utc:
        next_cursor = min(cursor + hourly_step, end_utc)
        next_offset = next_cursor.astimezone(tz).utcoffset()

        if next_offset != previous_offset:
            low = cursor
            high = next_cursor
            while (high - low) > timedelta(seconds=1):
                midpoint = low + (high - low) / 2
                midpoint = midpoint.replace(microsecond=0)
                if midpoint <= low:
                    midpoint = low + timedelta(seconds=1)

                midpoint_offset = midpoint.astimezone(tz).utcoffset()
                if midpoint_offset == previous_offset:
                    low = midpoint
                else:
                    high = midpoint

            return high.replace(microsecond=0)

        cursor = next_cursor
        previous_offset = next_offset

    raise ValueError(f"No DST offset change found for {timezone_name} in {year}-{month:02d}")


with DAG(
    dag_id=DAG_ID,
    start_date=datetime(2025, 1, 1),
    schedule="0 0 1 1 *",
    catchup=False,
    max_active_runs=1,
    tags=["dst", "timezone", "annual", "postgres"],
    description="Updates two Postgres tables with yearly DST start and end timestamps.",
) as dag:
    @task
    def update_dst_tables() -> None:
        context = get_current_context()
        current_year = context["logical_date"].in_timezone(DST_TIMEZONE).year
        dst_start_utc = _find_transition_utc(current_year, 3, DST_TIMEZONE)
        dst_end_utc = _find_transition_utc(current_year, 11, DST_TIMEZONE)

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        with hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    f"""
                    UPDATE {START_TABLE}
                    SET transition_utc = %s, updated_at = NOW()
                    WHERE id = %s
                    """,
                    (dst_start_utc, ROW_ID),
                )
                cursor.execute(
                    f"""
                    UPDATE {END_TABLE}
                    SET transition_utc = %s, updated_at = NOW()
                    WHERE id = %s
                    """,
                    (dst_end_utc, ROW_ID),
                )
            conn.commit()

    update_dst_tables()
