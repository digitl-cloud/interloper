"""The API's settings section, and the bundle of every section the API reads.

The API reads its own section (``smtp``), the database package's (``auth``,
``encryption``, ``quota``), the deployment's ``server`` and, when the agent
package is installed, ``agent``. `ApiSettings` carries them from the command
that reads them to the application and its routes.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, ClassVar

from interloper.settings import ServerSettings, Settings
from interloper_db.settings import AuthSettings, EncryptionSettings, QuotaSettings
from pydantic import Field

if TYPE_CHECKING:
    from interloper_agent.settings import AgentSettings


class SmtpSettings(Settings):
    """SMTP settings for sending invitation emails."""

    public: ClassVar[frozenset[str]] = frozenset({"host", "port", "from_addr"})

    host: str = Field(default="", description="SMTP host; sending is enabled once host, user and password are set.")
    port: int = Field(default=587, description="SMTP port.")
    user: str = Field(default="", description="SMTP user.")
    password: str = Field(default="", description="SMTP password.")
    from_addr: str = Field(default="noreply@interloper.dev", description="Sender address of invitation emails.")

    @property
    def enabled(self) -> bool:
        """SMTP is enabled when host, user, and password are all set."""
        return bool(self.host and self.user and self.password)


@dataclass(frozen=True)
class ApiSettings:
    """Every section the API reads, as the command serving it read them.

    ``agent`` is ``None`` when the agent package is not installed.
    """

    server: ServerSettings
    auth: AuthSettings
    smtp: SmtpSettings
    encryption: EncryptionSettings
    quota: QuotaSettings
    agent: AgentSettings | None = None

    @classmethod
    def get(cls) -> ApiSettings:
        """Read each section the way this process runs with it.

        Returns:
            The sections, ``agent`` included when its package is installed.
        """
        try:
            from interloper_agent.settings import AgentSettings
        except ImportError:
            agent = None
        else:
            agent = AgentSettings.get()
        return cls(
            server=ServerSettings.get(),
            auth=AuthSettings.get(),
            smtp=SmtpSettings.get(),
            encryption=EncryptionSettings.get(),
            quota=QuotaSettings.get(),
            agent=agent,
        )
