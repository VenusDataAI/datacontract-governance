"""
Contract breach notifier: sends Slack webhook messages on data contract violations.
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

import requests

logger = logging.getLogger(__name__)

_DEFAULT_TIMEOUT_SECONDS = 10


class ContractBreachNotifier:
    """
    Sends a formatted Slack message when a data contract breach is detected.

    Configuration:
        SLACK_WEBHOOK_URL: Environment variable containing the Slack incoming
                           webhook URL. If not set or empty, notifications are
                           silently skipped with a warning log.
    """

    def __init__(
        self,
        webhook_url: str | None = None,
        enabled: bool | None = None,
    ) -> None:
        """
        Args:
            webhook_url: Slack webhook URL. Falls back to SLACK_WEBHOOK_URL env var.
            enabled: Override for enabling/disabling notifications. Falls back to
                     ALERTS_ENABLED env var (default: True).
        """
        self.webhook_url = webhook_url or os.environ.get("SLACK_WEBHOOK_URL", "")
        if enabled is None:
            env_val = os.environ.get("ALERTS_ENABLED", "true").lower()
            self.enabled = env_val not in ("false", "0", "no")
        else:
            self.enabled = enabled

    def notify(
        self,
        contract_name: str,
        layer: str,
        failed_rules: list[dict[str, Any]],
        offending_sample: list[dict[str, Any]] | None = None,
        extra_context: dict[str, Any] | None = None,
    ) -> bool:
        """
        Send a Slack notification about a contract breach.

        Args:
            contract_name: Name/ID of the contract that was breached.
            layer: Medallion layer (bronze, silver, gold).
            failed_rules: List of failed rule dicts from ContractBreachError.
            offending_sample: Up to 3 offending rows as list of dicts.
            extra_context: Optional extra metadata to append to the message.

        Returns:
            True if the notification was sent successfully, False otherwise.
        """
        if not self.enabled:
            logger.info("Alerts disabled — skipping Slack notification.")
            return False

        if not self.webhook_url:
            logger.warning(
                "SLACK_WEBHOOK_URL not configured — cannot send breach notification."
            )
            return False

        payload = self._build_payload(
            contract_name=contract_name,
            layer=layer,
            failed_rules=failed_rules,
            offending_sample=offending_sample or [],
            extra_context=extra_context or {},
        )

        try:
            response = requests.post(
                self.webhook_url,
                json=payload,
                timeout=_DEFAULT_TIMEOUT_SECONDS,
            )
            response.raise_for_status()
            logger.info(
                "Slack breach notification sent for contract '%s' (layer=%s).",
                contract_name,
                layer,
            )
            return True
        except (requests.RequestException, Exception) as exc:
            logger.error("Failed to send Slack notification: %s", exc)
            return False

    def _build_payload(
        self,
        contract_name: str,
        layer: str,
        failed_rules: list[dict[str, Any]],
        offending_sample: list[dict[str, Any]],
        extra_context: dict[str, Any],
    ) -> dict[str, Any]:
        """Build the Slack Block Kit message payload."""
        timestamp = datetime.now(timezone.utc).isoformat()
        rules_text = "\n".join(
            f"* *{r.get('rule_name', r.get('name', 'unknown'))}* "
            f"[{r.get('type', r.get('rule_type', ''))}] "
            f"on column `{r.get('column', '')}`: {r.get('message', '')}"
            for r in failed_rules[:10]  # cap at 10
        )

        sample_text = ""
        if offending_sample:
            sample_json = json.dumps(offending_sample[:3], default=str, indent=2)
            sample_text = f"\n*Offending sample (first 3 rows):*\n```{sample_json}```"

        extra_text = ""
        if extra_context:
            extra_text = (
                "\n*Extra context:*\n"
                + "\n".join(f"* {k}: {v}" for k, v in extra_context.items())
            )

        blocks = [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": "Data Contract Breach Detected",
                    "emoji": True,
                },
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*Contract:*\n`{contract_name}`"},
                    {"type": "mrkdwn", "text": f"*Layer:*\n`{layer.upper()}`"},
                    {"type": "mrkdwn", "text": f"*Timestamp:*\n{timestamp}"},
                    {
                        "type": "mrkdwn",
                        "text": f"*Failed Rules:*\n{len(failed_rules)}",
                    },
                ],
            },
            {"type": "divider"},
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*Failed Rules:*\n{rules_text}",
                },
            },
        ]

        if sample_text or extra_text:
            blocks.append(
                {
                    "type": "section",
                    "text": {
                        "type": "mrkdwn",
                        "text": (sample_text + extra_text).strip(),
                    },
                }
            )

        return {
            "username": "DataContract Bot",
            "icon_emoji": ":shield:",
            "blocks": blocks,
        }
