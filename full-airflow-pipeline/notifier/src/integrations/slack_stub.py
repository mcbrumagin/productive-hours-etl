"""
Slack Integration Stub

This module provides a stub implementation for Slack notifications.
In production, configure SLACK_WEBHOOK_URL with a real webhook.

=============================================================================
INTEGRATION GUIDE
=============================================================================

1. Create a Slack App:
   - Go to: https://api.slack.com/apps
   - Click "Create New App" > "From scratch"
   - Name it (e.g., "ShyftOff Alerts") and select your workspace

2. Enable Incoming Webhooks:
   - In your app settings, go to "Incoming Webhooks"
   - Toggle "Activate Incoming Webhooks" to ON
   - Click "Add New Webhook to Workspace"
   - Select the channel for alerts
   - Copy the Webhook URL

3. Configure Environment:
   - Set SLACK_WEBHOOK_URL in your .env file
   - Example: SLACK_WEBHOOK_URL=https://hooks.slack.com/services/<etc>

4. Documentation:
   - Webhook docs: https://api.slack.com/messaging/webhooks
   - Message formatting: https://api.slack.com/reference/surfaces/formatting
   - Block Kit Builder: https://app.slack.com/block-kit-builder

5. Advanced Options:
   - For richer notifications, consider using the Slack Web API instead
   - Docs: https://api.slack.com/web
   - Python SDK: https://github.com/slackapi/python-slack-sdk

=============================================================================
"""

import os
import logging
import requests
from typing import List, Optional

log = logging.getLogger(__name__)

SLACK_WEBHOOK_URL = os.environ.get('SLACK_WEBHOOK_URL', '')


def send_slack_alert(
    alert_type: str,
    message: str,
    intervals: Optional[List[str]] = None
) -> dict:
    """
    Send an alert to Slack via webhook.
    
    Args:
        alert_type: Type of alert (e.g., 'DATA_GAP')
        message: Alert message
        intervals: Optional list of affected intervals
        
    Returns:
        dict with 'sent' (bool) and 'detail' (str)
    """
    
    # Check if Slack is configured
    if not SLACK_WEBHOOK_URL:
        log.info("Slack webhook not configured - skipping Slack notification")
        return {
            'sent': False,
            'detail': 'SLACK_WEBHOOK_URL not configured'
        }
    
    # Build Slack message payload
    # Using Block Kit for rich formatting
    # Preview at: https://app.slack.com/block-kit-builder
    
    blocks = [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": f"🚨 ShyftOff Alert: {alert_type}",
                "emoji": True
            }
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": message
            }
        }
    ]
    
    # Add intervals if provided
    if intervals and len(intervals) > 0:
        interval_text = "\n".join([f"• `{i}`" for i in intervals[:10]])
        if len(intervals) > 10:
            interval_text += f"\n_...and {len(intervals) - 10} more_"
        
        blocks.append({
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": f"*Missing Intervals:*\n{interval_text}"
            }
        })
    
    payload = {
        "blocks": blocks,
        "text": f"ShyftOff Alert: {alert_type} - {message}"  # Fallback text
    }
    
    # =========================================================================
    # STUB: In production, this would actually send the request
    # =========================================================================
    
    log.info(f"[SLACK STUB] Would send to: {SLACK_WEBHOOK_URL[:50]}...")
    log.info(f"[SLACK STUB] Payload: {payload}")
    
    # Uncomment below to actually send (requires valid webhook URL):
    # try:
    #     response = requests.post(
    #         SLACK_WEBHOOK_URL,
    #         json=payload,
    #         headers={'Content-Type': 'application/json'},
    #         timeout=10
    #     )
    #     response.raise_for_status()
    #     return {'sent': True, 'detail': 'Message sent successfully'}
    # except requests.exceptions.RequestException as e:
    #     log.error(f"Slack webhook failed: {e}")
    #     return {'sent': False, 'detail': str(e)}
    
    return {
        'sent': False,
        'detail': 'STUB: Slack integration not enabled (see slack_stub.py for setup guide)'
    }
