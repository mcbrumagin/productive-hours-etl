"""
ShyftOff ETL DAG - Productive Hours Pipeline

This DAG performs the full ETL process:
1. Load CSV data into raw.events table (TRUNCATE + COPY for idempotency)
2. Transform events into 30-minute interval productive hours
3. Validate results

Schedule: Hourly (can also be triggered manually)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable
import os
import logging

# =============================================================================
# Configuration
# =============================================================================

POSTGRES_CONN_ID = 'shyftoff_postgres'
CSV_PATH = '/opt/airflow/data/shyftoff_events.csv'

default_args = {
    'owner': 'shyftoff',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


# =============================================================================
# Task Functions
# =============================================================================

def load_csv_to_postgres(**context):
    """
    Load CSV file into raw.events table.
    Uses TRUNCATE + COPY for idempotent full refresh.
    """
    log = logging.getLogger(__name__)
    
    # Check if CSV exists
    if not os.path.exists(CSV_PATH):
        log.warning(f"CSV file not found at {CSV_PATH}. Skipping load.")
        return {'rows_loaded': 0, 'status': 'skipped'}
    
    # Get database connection
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    try:
        # Truncate existing data (idempotent full refresh)
        log.info("Truncating raw.events table...")
        cursor.execute("TRUNCATE raw.events RESTART IDENTITY;")
        
        # Load CSV using COPY
        log.info(f"Loading CSV from {CSV_PATH}...")
        with open(CSV_PATH, 'r') as f:
            # Skip header row
            next(f)
            cursor.copy_expert(
                """
                COPY raw.events (done_on, extension, action, details)
                FROM STDIN WITH (FORMAT CSV, NULL 'None')
                """,
                f
            )
        
        # Get row count
        cursor.execute("SELECT COUNT(*) FROM raw.events;")
        row_count = cursor.fetchone()[0]
        
        conn.commit()
        log.info(f"Successfully loaded {row_count} rows into raw.events")
        
        return {'rows_loaded': row_count, 'status': 'success'}
        
    except Exception as e:
        conn.rollback()
        log.error(f"Error loading CSV: {e}")
        raise
    finally:
        cursor.close()
        conn.close()


def transform_productive_hours(**context):
    """
    Execute the transformation function to calculate productive hours.
    """
    log = logging.getLogger(__name__)
    
    # Check if simulated data should be included
    include_simulated = Variable.get('include_simulated', default_var='false').lower() == 'true'
    log.info(f"Include simulated data: {include_simulated}")
    
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    try:
        log.info("Executing transform_productive_hours function...")
        cursor.execute(
            "SELECT * FROM staging.transform_productive_hours(%s);",
            (include_simulated,)
        )
        result = cursor.fetchone()
        rows_processed, intervals_created = result
        
        conn.commit()
        log.info(f"Transform complete: {rows_processed} events processed, {intervals_created} intervals created")
        
        return {
            'rows_processed': rows_processed,
            'intervals_created': intervals_created,
            'status': 'success'
        }
        
    except Exception as e:
        conn.rollback()
        log.error(f"Error in transformation: {e}")
        raise
    finally:
        cursor.close()
        conn.close()


def validate_results(**context):
    """
    Run validation checks on the transformed data.
    """
    log = logging.getLogger(__name__)
    
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    validations = []
    
    try:
        # Check 1: Row count in production table
        cursor.execute("SELECT COUNT(*) FROM prod.productive_hours;")
        prod_count = cursor.fetchone()[0]
        validations.append(f"Production rows: {prod_count}")
        
        # Check 2: Verify no values exceed 0.5
        cursor.execute("""
            SELECT COUNT(*) 
            FROM prod.productive_hours 
            WHERE productive_hours > 0.5;
        """)
        violations = cursor.fetchone()[0]
        if violations > 0:
            raise ValueError(f"Found {violations} rows with productive_hours > 0.5")
        validations.append("Max hours check: PASSED")
        
        # Check 3: Verify interval alignment (all on :00 or :30)
        cursor.execute("""
            SELECT COUNT(*) 
            FROM prod.productive_hours 
            WHERE EXTRACT(MINUTE FROM interval_start) NOT IN (0, 30);
        """)
        misaligned = cursor.fetchone()[0]
        if misaligned > 0:
            raise ValueError(f"Found {misaligned} rows with misaligned intervals")
        validations.append("Interval alignment check: PASSED")
        
        # Check 4: Sample output
        cursor.execute("""
            SELECT extension, interval_start, productive_hours
            FROM prod.productive_hours
            ORDER BY interval_start, extension
            LIMIT 5;
        """)
        sample = cursor.fetchall()
        log.info(f"Sample output: {sample}")
        
        log.info(f"Validation complete: {'; '.join(validations)}")
        return {'validations': validations, 'status': 'success'}
        
    except Exception as e:
        log.error(f"Validation failed: {e}")
        raise
    finally:
        cursor.close()
        conn.close()


# =============================================================================
# DAG Definition
# =============================================================================

with DAG(
    dag_id='shyftoff_etl',
    default_args=default_args,
    description='ETL pipeline for ShyftOff productive hours calculation',
    schedule_interval='@hourly',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['shyftoff', 'etl', 'productive-hours'],
) as dag:
    
    # Task 1: Load CSV
    load_csv_task = PythonOperator(
        task_id='load_csv',
        python_callable=load_csv_to_postgres,
        provide_context=True,
    )
    
    # Task 2: Transform data
    transform_task = PythonOperator(
        task_id='transform_productive_hours',
        python_callable=transform_productive_hours,
        provide_context=True,
    )
    
    # Task 3: Validate results
    validate_task = PythonOperator(
        task_id='validate_results',
        python_callable=validate_results,
        provide_context=True,
    )
    
    # Define task dependencies
    load_csv_task >> transform_task >> validate_task
