"""
E-mail alerts over SMTP.

The settings live in one Secret Manager secret (JSON), so no address is in the repository:

    {"host": "smtp.gmail.com", "port": 465, "user": "you@gmail.com", "password": "<app password>", "to": ["you@gmail.com"]}
"""

import json
import smtplib
import ssl
from collections.abc import Callable
from dataclasses import dataclass, field
from email.message import EmailMessage
from types import TracebackType
from typing import Final, Protocol

SUBJECT_PREFIX: Final = "[firms-ua]"


@dataclass(frozen=True, slots=True, kw_only=True)
class AlertConfig:
    """
    SMTP server, login and recipients; the password is never printed.
    """

    host: str
    port: int
    user: str
    password: str = field(repr=False)
    to: tuple[str, ...]


def parse_config(raw: str) -> AlertConfig:
    """
    Read the JSON secret.

    Raises:
        ValueError: a field is missing or there is no recipient.
    """
    data = json.loads(raw)
    try:
        config = AlertConfig(
            host=str(data["host"]), port=int(data["port"]), user=str(data["user"]), password=str(data["password"]), to=tuple(data["to"])
        )
    except KeyError as err:
        msg = f"alert secret lacks {err}"
        raise ValueError(msg) from err
    if not config.to:
        msg = "alert secret has no recipient"
        raise ValueError(msg)
    return config


def compose(config: AlertConfig, subject: str, body: str) -> EmailMessage:
    """
    Build the message from the configured sender to every recipient.
    """
    message = EmailMessage()
    message["From"] = config.user
    message["To"] = ", ".join(config.to)
    message["Subject"] = f"{SUBJECT_PREFIX} {subject}"
    message.set_content(body)
    return message


class SmtpClient(Protocol):
    """
    The part of `smtplib.SMTP_SSL` that sending uses.
    """

    def login(self, user: str, password: str) -> object:
        """
        Authenticate.
        """
        ...

    def send_message(self, msg: EmailMessage) -> object:
        """
        Send one message.
        """
        ...

    def __enter__(self) -> SmtpClient:
        """
        Open the connection.
        """
        ...

    def __exit__(self, exc_type: type[BaseException] | None, exc_value: BaseException | None, tb: TracebackType | None) -> None:
        """
        Close the connection.
        """
        ...


def _smtp_ssl(host: str, port: int) -> SmtpClient:
    return smtplib.SMTP_SSL(host, port, context=ssl.create_default_context(), timeout=30)


def send(config: AlertConfig, message: EmailMessage, connect: Callable[[str, int], SmtpClient] = _smtp_ssl) -> None:
    """
    Send `message` over implicit TLS (port 465).
    """
    with connect(config.host, config.port) as smtp:
        smtp.login(config.user, config.password)
        smtp.send_message(message)
