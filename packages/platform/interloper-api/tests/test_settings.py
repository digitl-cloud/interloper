"""Tests for ``interloper_api.settings``."""

import sys

import pytest
from interloper.settings import ServerSettings
from interloper_agent.settings import AgentSettings
from interloper_db.settings import EncryptionSettings

from interloper_api.settings import ApiSettings, SmtpSettings


@pytest.fixture(autouse=True)
def _no_ambient_yaml(tmp_path, monkeypatch: pytest.MonkeyPatch):
    """Run each test where no ``interloper.yaml`` can be discovered."""
    monkeypatch.chdir(tmp_path)


def test_the_api_declares_its_own_section():
    """The section is read from the block and the variables of the name the API declares."""
    assert SmtpSettings.section() == "smtp"
    assert SmtpSettings.declared()["smtp"].extension == "api"


def test_every_public_name_reaches_a_field():
    """A public name is a field of the section."""
    assert {name.partition(".")[0] for name in SmtpSettings.public} <= set(SmtpSettings.model_fields)


def test_the_api_reads_each_section_as_the_process_runs_with_it():
    """The bundle holds the active sections, the agent's included when its package is installed."""
    server = ServerSettings(port=3100)
    ServerSettings.activate(server)
    EncryptionSettings.activate(EncryptionSettings(key="key-material"))

    settings = ApiSettings.get()

    assert settings.server is server
    assert settings.encryption.key == "key-material"
    assert isinstance(settings.agent, AgentSettings)


def test_the_api_reads_no_agent_section_where_the_agent_package_is_not_installed(monkeypatch: pytest.MonkeyPatch):
    """An API installed without the agent holds no agent section."""
    monkeypatch.setitem(sys.modules, "interloper_agent.settings", None)

    assert ApiSettings.get().agent is None


def test_smtp_is_enabled_once_host_user_and_password_are_set():
    """Sending needs the three; any one missing keeps it off."""
    assert SmtpSettings(host="smtp.example.com", user="me", password="secret").enabled is True
    assert SmtpSettings(host="smtp.example.com", user="me").enabled is False
