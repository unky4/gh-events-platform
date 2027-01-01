"""Alerts (ADR-0020): every alert goes to ``logs/alerts.log`` under the storage root, and by email if SMTP is set.

SMTP settings come from the environment (``.env``, git-ignored; names in ``.env.example``):

    GH_ALERT_SMTP_HOST   e.g. smtp.gmail.com
    GH_ALERT_SMTP_PORT   465 (SSL, default) or 587 (STARTTLS)
    GH_ALERT_SMTP_USER   the sending account
    GH_ALERT_SMTP_PASSWORD  an app password, never the account password
    GH_ALERT_EMAIL_TO    recipient(s), comma-separated

Without them, alerts are only logged (dev, tests). A failure to send is itself logged, never raised: the alert
path must not crash the sensor that calls it, or the next alert is lost too.
"""

from __future__ import annotations

import logging
import os
import smtplib
import ssl
from dataclasses import dataclass
from datetime import UTC, datetime
from email.message import EmailMessage
from pathlib import Path

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Smtp:
    host: str
    port: int
    user: str
    password: str
    to: list[str]

    @classmethod
    def from_env(cls) -> Smtp | None:
        env = os.environ
        needed = ("GH_ALERT_SMTP_HOST", "GH_ALERT_SMTP_USER", "GH_ALERT_SMTP_PASSWORD", "GH_ALERT_EMAIL_TO")
        if not all(env.get(k) for k in needed):
            return None
        return cls(
            host=env["GH_ALERT_SMTP_HOST"],
            port=int(env.get("GH_ALERT_SMTP_PORT", "465")),
            user=env["GH_ALERT_SMTP_USER"],
            password=env["GH_ALERT_SMTP_PASSWORD"],
            to=[a.strip() for a in env["GH_ALERT_EMAIL_TO"].split(",") if a.strip()],
        )


def _send(smtp: Smtp, subject: str, body: str) -> None:
    msg = EmailMessage()
    msg["From"], msg["To"], msg["Subject"] = smtp.user, ", ".join(smtp.to), subject
    msg.set_content(body)
    context = ssl.create_default_context()
    if smtp.port == 465:
        with smtplib.SMTP_SSL(smtp.host, smtp.port, context=context, timeout=30) as s:
            s.login(smtp.user, smtp.password)
            s.send_message(msg)
    else:
        with smtplib.SMTP(smtp.host, smtp.port, timeout=30) as s:
            s.starttls(context=context)
            s.login(smtp.user, smtp.password)
            s.send_message(msg)


def alert(root: Path | str, subject: str, body: str, smtp: Smtp | None = None) -> bool:
    """Log the alert, then email it. Returns True if an email was sent."""
    subject = f"[gh-events] {subject}"
    path = Path(root) / "logs" / "alerts.log"
    path.parent.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    with path.open("a") as f:
        f.write(f"{stamp} {subject}\n" + "".join(f"    {line}\n" for line in body.splitlines()))
    smtp = smtp if smtp is not None else Smtp.from_env()
    if smtp is None:
        return False
    try:
        _send(smtp, subject, body)
        return True
    except Exception as e:  # noqa: BLE001 - see module docstring
        with path.open("a") as f:
            f.write(f"{stamp} email NOT sent ({type(e).__name__}: {e}); the alert above is only in this log\n")
        log.error("alert email failed: %s", e)
        return False


def warn(root: Path | str, subject: str, body: str = "") -> None:
    """A warning (ADR-0022): the source is unusual, nothing is wrong with our data. Logged, never emailed: ~20 a
    year by design, and an email for each would train us to ignore the emails that matter."""
    path = Path(root) / "logs" / "alerts.log"
    path.parent.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    with path.open("a") as f:
        f.write(f"{stamp} [gh-events] WARN {subject}\n" + "".join(f"    {line}\n" for line in body.splitlines()))
