"""
ShyftOff Event Simulator

Generates realistic event data for testing the pipeline.
Events are inserted into the `simulator.events` table, keeping
them separate from production data.

Usage:
    docker-compose --profile simulator up simulator

Cleanup:
    TRUNCATE simulator.events;
    -- or --
    DROP SCHEMA simulator CASCADE;

Configuration (via environment variables):
    SIMULATION_INTERVAL_SECONDS: Time between event batches (default: 5)
    SIMULATION_EXTENSIONS: Comma-separated list of simulated users
"""

import os
import random
import time
import logging
from datetime import datetime, timedelta
from typing import List, Tuple
import psycopg2
from psycopg2.extras import execute_values

# =============================================================================
# Configuration
# =============================================================================

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
log = logging.getLogger(__name__)

# Database connection
DB_CONFIG = {
    'host': os.environ.get('SHYFTOFF_DB_HOST', 'postgres'),
    'port': int(os.environ.get('SHYFTOFF_DB_PORT', 5432)),
    'dbname': os.environ.get('SHYFTOFF_DB_NAME', 'shyftoff'),
    'user': os.environ.get('SHYFTOFF_DB_USER', 'shyftoff'),
    'password': os.environ.get('SHYFTOFF_DB_PASSWORD', ''),
}

# Simulation settings
INTERVAL_SECONDS = int(os.environ.get('SIMULATION_INTERVAL_SECONDS', 5))
EXTENSIONS = os.environ.get('SIMULATION_EXTENSIONS', 'SimUser1,SimUser2,SimUser3').split(',')

# =============================================================================
# Event Generation Logic
# =============================================================================

# Possible actions and their weights (more common actions have higher weights)
ACTIONS = [
    ('ONLINE', 'None', 20),
    ('OFFLINE', 'None', 5),
    ('OFFLINE', 'Break', 10),
    ('OFFLINE', 'Backoffice', 8),  # Productive!
    ('OFFLINE', 'Meeting', 5),
    ('OFFLINE', 'EOD', 3),
    ('REMVCEON', 'webrtc,TODO,', 25),  # Productive!
    ('REMVCEOFF', 'Agent disconnected', 15),
    ('REMVCEOFF', 'Call dropped', 5),
    ('LOGON', 'None', 5),
    ('LOGOFF', 'None', 5),
    ('LOGOFF', 'Session Inactive', 3),
    ('CALLSMODE', '1', 8),
    ('CALLSMODE', '0', 8),
]

# State machine for realistic event sequences
# Maps current state to possible next states
STATE_TRANSITIONS = {
    'OFFLINE': ['LOGON', 'ONLINE'],
    'ONLINE': ['OFFLINE', 'REMVCEON', 'CALLSMODE'],
    'REMVCEON': ['REMVCEOFF', 'OFFLINE', 'CALLSMODE'],
    'REMVCEOFF': ['REMVCEON', 'OFFLINE', 'ONLINE'],
    'LOGON': ['ONLINE'],
    'LOGOFF': ['LOGON'],
    'CALLSMODE': ['ONLINE', 'OFFLINE', 'REMVCEON', 'REMVCEOFF'],
}


class AgentState:
    """Tracks the state of a simulated agent."""
    
    def __init__(self, extension: str):
        self.extension = extension
        self.current_state = 'OFFLINE'
        self.last_event_time = datetime.now()
    
    def generate_next_event(self) -> Tuple[datetime, str, str, str]:
        """
        Generate the next realistic event for this agent.
        
        Returns:
            Tuple of (timestamp, extension, action, details)
        """
        # Advance time by a random amount (1-60 seconds)
        time_delta = timedelta(seconds=random.randint(1, 60))
        self.last_event_time += time_delta
        
        # Get possible next states
        possible_next = STATE_TRANSITIONS.get(self.current_state, ['ONLINE'])
        
        # Filter actions to only those that match possible next states
        valid_actions = [
            (action, details, weight)
            for action, details, weight in ACTIONS
            if action in possible_next
        ]
        
        if not valid_actions:
            # Fallback to any action
            valid_actions = ACTIONS
        
        # Weighted random selection
        total_weight = sum(w for _, _, w in valid_actions)
        r = random.uniform(0, total_weight)
        
        cumulative = 0
        selected_action = 'ONLINE'
        selected_details = 'None'
        
        for action, details, weight in valid_actions:
            cumulative += weight
            if r <= cumulative:
                selected_action = action
                selected_details = details
                break
        
        # Update state
        self.current_state = selected_action
        
        return (
            self.last_event_time,
            self.extension,
            selected_action,
            selected_details
        )


def get_db_connection():
    """Create a database connection with retry logic."""
    max_retries = 5
    retry_delay = 5
    
    for attempt in range(max_retries):
        try:
            conn = psycopg2.connect(**DB_CONFIG)
            return conn
        except psycopg2.OperationalError as e:
            if attempt < max_retries - 1:
                log.warning(f"Database connection failed, retrying in {retry_delay}s... ({e})")
                time.sleep(retry_delay)
            else:
                raise


def insert_events(conn, events: List[Tuple]):
    """Insert events into simulator.events table."""
    if not events:
        return
    
    cursor = conn.cursor()
    try:
        execute_values(
            cursor,
            """
            INSERT INTO simulator.events (done_on, extension, action, details)
            VALUES %s
            """,
            events
        )
        conn.commit()
        log.info(f"Inserted {len(events)} simulated events")
    except Exception as e:
        conn.rollback()
        log.error(f"Failed to insert events: {e}")
        raise
    finally:
        cursor.close()


def run_simulator():
    """Main simulator loop."""
    log.info("=" * 60)
    log.info("ShyftOff Event Simulator Starting")
    log.info("=" * 60)
    log.info(f"Extensions: {EXTENSIONS}")
    log.info(f"Interval: {INTERVAL_SECONDS} seconds")
    log.info("Events will be inserted into: simulator.events")
    log.info("=" * 60)
    
    # Initialize agent states
    agents = [AgentState(ext.strip()) for ext in EXTENSIONS]
    
    # Connect to database
    conn = get_db_connection()
    log.info("Connected to database")
    
    try:
        while True:
            # Generate events for each agent
            events = []
            for agent in agents:
                # Each agent generates 1-3 events per interval
                num_events = random.randint(1, 3)
                for _ in range(num_events):
                    event = agent.generate_next_event()
                    events.append(event)
                    log.debug(f"Generated: {event}")
            
            # Insert events
            insert_events(conn, events)
            
            # Wait for next interval
            time.sleep(INTERVAL_SECONDS)
            
    except KeyboardInterrupt:
        log.info("Simulator stopped by user")
    finally:
        conn.close()
        log.info("Database connection closed")


# =============================================================================
# Entry Point
# =============================================================================

if __name__ == '__main__':
    run_simulator()
