"""
Alert settings, messages and sending, with a fake SMTP client.
"""

import json
from email.message import EmailMessage
from types import TracebackType

import pytest

from firms_ua.monitoring import alerts

SECRET = json.dumps({"host": "smtp.example", "port": 465, "user": "bot@example.org", "password": "pw", "to": ["a@example.org"]})


class FakeSmtp:
    """
    Records the login and the messages instead of connecting.
    """

    def __init__(self) -> None:
        """
        Start empty.
        """
        self.logins: list[tuple[str, str]] = []
        self.sent: list[EmailMessage] = []

    def login(self, user: str, password: str) -> None:
        """
        Record the login.
        """
        self.logins.append((user, password))

    def send_message(self, msg: EmailMessage) -> None:
        """
        Record the message.
        """
        self.sent.append(msg)

    def __enter__(self) -> FakeSmtp:
        """
        Return itself.
        """
        return self

    def __exit__(self, exc_type: type[BaseException] | None, exc_value: BaseException | None, tb: TracebackType | None) -> None:
        """
        Nothing to close.
        """


def test_parse_compose_and_send() -> None:
    """
    The secret parses, the password stays out of repr, and the message goes to every recipient.
    """
    config = alerts.parse_config(SECRET)
    assert "pw" not in repr(config)
    message = alerts.compose(config, "run failed: x", "body")
    assert message["Subject"] == "[firms-ua] run failed: x"
    assert message["To"] == "a@example.org"
    smtp = FakeSmtp()
    alerts.send(config, message, connect=lambda host, port: smtp)  # noqa: ARG005
    assert smtp.logins == [("bot@example.org", "pw")]
    assert smtp.sent == [message]


def test_incomplete_secret_is_refused() -> None:
    """
    A missing field or an empty recipient list is an error, not a silent no-op.
    """
    with pytest.raises(ValueError, match="lacks"):
        alerts.parse_config(json.dumps({"host": "h"}))
    with pytest.raises(ValueError, match="no recipient"):
        alerts.parse_config(json.dumps({**json.loads(SECRET), "to": []}))
