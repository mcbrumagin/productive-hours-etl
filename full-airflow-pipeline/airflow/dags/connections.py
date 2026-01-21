"""
Airflow Connection Setup

This module creates the necessary Airflow connections on startup.
Import this in your DAGs or run as a standalone script.
"""

from airflow import settings
from airflow.models import Connection
import os


def create_shyftoff_connection():
    """
    Create the PostgreSQL connection for ShyftOff database.
    Uses environment variables for configuration.
    """
    conn_id = 'shyftoff_postgres'
    
    session = settings.Session()
    
    # Check if connection already exists
    existing = session.query(Connection).filter(Connection.conn_id == conn_id).first()
    
    if existing:
        # Update existing connection
        existing.host = os.environ.get('SHYFTOFF_DB_HOST', 'postgres')
        existing.port = int(os.environ.get('SHYFTOFF_DB_PORT', 5432))
        existing.schema = os.environ.get('SHYFTOFF_DB_NAME', 'shyftoff')
        existing.login = os.environ.get('SHYFTOFF_DB_USER', 'shyftoff')
        existing.password = os.environ.get('SHYFTOFF_DB_PASSWORD', '')
    else:
        # Create new connection
        conn = Connection(
            conn_id=conn_id,
            conn_type='postgres',
            host=os.environ.get('SHYFTOFF_DB_HOST', 'postgres'),
            port=int(os.environ.get('SHYFTOFF_DB_PORT', 5432)),
            schema=os.environ.get('SHYFTOFF_DB_NAME', 'shyftoff'),
            login=os.environ.get('SHYFTOFF_DB_USER', 'shyftoff'),
            password=os.environ.get('SHYFTOFF_DB_PASSWORD', ''),
        )
        session.add(conn)
    
    session.commit()
    session.close()
    
    return conn_id


# Auto-create connection when module is imported
try:
    create_shyftoff_connection()
except Exception as e:
    # Silently fail if database isn't ready yet
    # Connection will be created on next import
    pass
