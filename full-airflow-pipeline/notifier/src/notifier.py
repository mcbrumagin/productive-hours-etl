"""
ShyftOff Alert Notifier Service

A simple Flask API that receives alert notifications from Airflow
and dispatches them to configured integrations (Slack, Email, etc.).

This service demonstrates the alerting architecture. In production,
you would configure real credentials for the integrations.
"""

from flask import Flask, request, jsonify
import logging
import os

from .integrations.slack_stub import send_slack_alert
from .integrations.email_stub import send_email_alert

# =============================================================================
# Configuration
# =============================================================================

app = Flask(__name__)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
log = logging.getLogger(__name__)


# =============================================================================
# API Endpoints
# =============================================================================

@app.route('/health', methods=['GET'])
def health_check():
    """Health check endpoint for container orchestration."""
    return jsonify({'status': 'healthy', 'service': 'shyftoff-notifier'})


@app.route('/alert', methods=['POST'])
def receive_alert():
    """
    Receive alert from Airflow and dispatch to configured channels.
    
    Expected JSON payload:
    {
        "alert_type": "DATA_GAP",
        "missing_count": 5,
        "intervals": ["2024-10-01 10:00:00", ...],
        "message": "Found 5 missing data intervals..."
    }
    """
    try:
        data = request.get_json()
        
        if not data:
            return jsonify({'error': 'No JSON payload provided'}), 400
        
        alert_type = data.get('alert_type', 'UNKNOWN')
        message = data.get('message', 'No message provided')
        missing_count = data.get('missing_count', 0)
        intervals = data.get('intervals', [])
        
        log.info(f"Received alert: {alert_type} - {message}")
        
        # =====================================================================
        # Dispatch to all configured integrations
        # =====================================================================
        
        results = {
            'logged': True,
            'integrations': {}
        }
        
        # Always log to stdout
        log.warning(f"🚨 ALERT [{alert_type}]: {message}")
        if intervals:
            log.warning(f"   Missing intervals: {intervals[:5]}{'...' if len(intervals) > 5 else ''}")
        
        # Try Slack (if configured)
        slack_result = send_slack_alert(alert_type, message, intervals)
        results['integrations']['slack'] = slack_result
        
        # Try Email (if configured)
        email_result = send_email_alert(alert_type, message, intervals)
        results['integrations']['email'] = email_result
        
        return jsonify({
            'status': 'received',
            'alert_type': alert_type,
            'results': results
        }), 200
        
    except Exception as e:
        log.error(f"Error processing alert: {e}")
        return jsonify({'error': str(e)}), 500


@app.route('/test', methods=['POST'])
def test_integrations():
    """
    Test endpoint to verify integration stubs are working.
    """
    test_alert = {
        'alert_type': 'TEST',
        'message': 'This is a test alert from the notifier service.',
        'intervals': ['2024-01-01 00:00:00', '2024-01-01 00:30:00']
    }
    
    log.info("Running integration tests...")
    
    results = {
        'slack': send_slack_alert('TEST', test_alert['message'], test_alert['intervals']),
        'email': send_email_alert('TEST', test_alert['message'], test_alert['intervals']),
    }
    
    return jsonify({
        'status': 'test_complete',
        'results': results
    }), 200


# =============================================================================
# Main Entry Point
# =============================================================================

if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5000))
    log.info(f"Starting ShyftOff Notifier Service on port {port}")
    app.run(host='0.0.0.0', port=port, debug=False)
