"""
ShyftOff Alerting DAG - Data Gap Detection

This DAG monitors for missing data intervals:
1. Check for gaps in productive hours data (past 24 hours)
2. Log alerts to database
3. Send notifications via notifier service (stub)

Schedule: Every 30 minutes
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests
import os
import logging

# =============================================================================
# Configuration
# =============================================================================

POSTGRES_CONN_ID = 'shyftoff_postgres'
NOTIFIER_URL = os.environ.get('NOTIFIER_URL', 'http://notifier:5000')
LOOKBACK_HOURS = 24

default_args = {
    'owner': 'shyftoff',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}


# =============================================================================
# Task Functions
# =============================================================================

def check_data_gaps(**context):
    """
    Query for missing data intervals in the past 24 hours.
    Returns list of missing intervals.
    """
    log = logging.getLogger(__name__)
    
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    try:
        log.info(f"Checking for data gaps in past {LOOKBACK_HOURS} hours...")
        cursor.execute(
            "SELECT * FROM prod.check_data_gaps(%s);",
            (LOOKBACK_HOURS,)
        )
        gaps = cursor.fetchall()
        
        if gaps:
            log.warning(f"Found {len(gaps)} missing intervals!")
            for interval, reason in gaps:
                log.warning(f"  - {interval}: {reason}")
        else:
            log.info("No data gaps found.")
        
        # Push to XCom for downstream tasks
        context['ti'].xcom_push(key='missing_intervals', value=gaps)
        
        return gaps
        
    finally:
        cursor.close()
        conn.close()


def should_alert(**context):
    """
    Branch based on whether there are gaps to alert on.
    """
    gaps = context['ti'].xcom_pull(key='missing_intervals', task_ids='check_data_gaps')
    
    if gaps and len(gaps) > 0:
        return 'log_alerts'
    else:
        return 'no_alerts_needed'


def log_alerts_to_db(**context):
    """
    Log alerts to the prod.alert_log table.
    """
    log = logging.getLogger(__name__)
    gaps = context['ti'].xcom_pull(key='missing_intervals', task_ids='check_data_gaps')
    
    if not gaps:
        log.info("No gaps to log.")
        return
    
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    try:
        for interval, reason in gaps:
            cursor.execute("""
                INSERT INTO prod.alert_log (alert_type, missing_interval, message)
                VALUES ('DATA_GAP', %s, %s);
            """, (interval, reason))
        
        conn.commit()
        log.info(f"Logged {len(gaps)} alerts to database.")
        
    finally:
        cursor.close()
        conn.close()


def send_notification(**context):
    """
    Send notification to the notifier service.
    This calls the notifier container's API endpoint.
    """
    log = logging.getLogger(__name__)
    gaps = context['ti'].xcom_pull(key='missing_intervals', task_ids='check_data_gaps')
    
    if not gaps:
        log.info("No gaps to notify about.")
        return
    
    # Format alert message
    alert_data = {
        'alert_type': 'DATA_GAP',
        'missing_count': len(gaps),
        'intervals': [str(interval) for interval, _ in gaps],
        'message': f"Found {len(gaps)} missing data intervals in the past {LOOKBACK_HOURS} hours."
    }
    
    try:
        # Call notifier service
        response = requests.post(
            f"{NOTIFIER_URL}/alert",
            json=alert_data,
            timeout=10
        )
        
        if response.status_code == 200:
            log.info(f"Notification sent successfully: {response.json()}")
        else:
            log.warning(f"Notifier returned status {response.status_code}: {response.text}")
            
    except requests.exceptions.RequestException as e:
        # Don't fail the DAG if notifier is unavailable
        log.warning(f"Could not reach notifier service: {e}")
        log.info("Alert was still logged to database.")


# =============================================================================
# DAG Definition
# =============================================================================

with DAG(
    dag_id='shyftoff_alerting',
    default_args=default_args,
    description='Monitor for data gaps and send alerts',
    schedule_interval='*/30 * * * *',  # Every 30 minutes
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['shyftoff', 'alerting', 'monitoring'],
) as dag:
    
    # Task 1: Check for gaps
    check_gaps_task = PythonOperator(
        task_id='check_data_gaps',
        python_callable=check_data_gaps,
        provide_context=True,
    )
    
    # Task 2: Branch based on results
    branch_task = BranchPythonOperator(
        task_id='should_alert',
        python_callable=should_alert,
        provide_context=True,
    )
    
    # Task 3a: No alerts needed (skip)
    no_alerts_task = EmptyOperator(
        task_id='no_alerts_needed',
    )
    
    # Task 3b: Log alerts to database
    log_alerts_task = PythonOperator(
        task_id='log_alerts',
        python_callable=log_alerts_to_db,
        provide_context=True,
    )
    
    # Task 4: Send notification
    notify_task = PythonOperator(
        task_id='send_notification',
        python_callable=send_notification,
        provide_context=True,
    )
    
    # Define task dependencies
    check_gaps_task >> branch_task
    branch_task >> [no_alerts_task, log_alerts_task]
    log_alerts_task >> notify_task
