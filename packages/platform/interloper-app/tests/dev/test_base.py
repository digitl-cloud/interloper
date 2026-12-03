"""Tests for ``interloper_app.dev.base``."""

from __future__ import annotations

import argparse
import logging
import os
import signal
from collections.abc import Callable
from pathlib import Path
from unittest import mock

import pytest

from interloper_app.dev import base as base_module
from interloper_app.dev.base import DevCommand
from interloper_app.dev.database import DevDatabase
from interloper_app.dev.platform import PlatformSpec
from interloper_app.dev.port import Port
from interloper_app.dev.project import DevProject, HeldExtension


def _args(
    *targets: str,
    port: int | None = 3100,
    no_browser: bool = False,
    files: list[str] | None = None,
    verbose: bool = False,
    run: bool = False,
) -> argparse.Namespace:
    return argparse.Namespace(
        targets=list(targets), port=port, no_browser=no_browser, files=files or [], verbose=verbose, run=run
    )


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> DevProject:
    project = DevProject(tmp_path, "Weather", tmp_path / "interloper.yaml", held=())
    monkeypatch.setattr(DevProject, "discover", classmethod(lambda cls, directory, files=(): project))
    monkeypatch.setattr(base_module.Port, "in_use", property(lambda self: False))
    monkeypatch.setattr(DevCommand, "_check_database", staticmethod(lambda root: None))
    monkeypatch.setattr("interloper.cli.console.configure_console_logging", lambda *args, **kwargs: None)
    monkeypatch.setattr(base_module.signal, "signal", mock.Mock())
    return project


@pytest.fixture
def served(monkeypatch: pytest.MonkeyPatch) -> tuple[list[PlatformSpec], mock.Mock, list[str]]:
    """Stand in for the platform, the file watch and the browser.

    Returns:
        The specs platforms were built with, the platform, and the links opened.
    """
    platform = mock.Mock()
    platform.wait_ready.return_value = True
    built: list[PlatformSpec] = []

    def make_platform(spec: PlatformSpec) -> mock.Mock:
        built.append(spec)
        platform.spec = spec
        return platform

    monkeypatch.setattr("interloper_app.dev.platform.Platform", make_platform)
    monkeypatch.setattr(base_module, "watch", lambda *args, **kwargs: iter([]))
    opened: list[str] = []
    monkeypatch.setattr(base_module.webbrowser, "open", opened.append)
    return built, platform, opened


def test_the_help_loads_none_of_the_platform(help_modules: Callable[..., set[str]]):
    assert {"fastapi", "sqlalchemy", "interloper_api", "interloper_db", "interloper_scheduler"}.isdisjoint(
        help_modules("dev", "--help")
    )


def test_windows_is_refused(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(base_module.sys, "platform", "win32")

    with pytest.raises(SystemExit, match="inside WSL"):
        DevCommand().run(_args())


def test_a_busy_port_is_refused_by_name(project: DevProject, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(base_module.Port, "in_use", property(lambda self: True))

    with pytest.raises(SystemExit, match="port 3100 is already in use"):
        DevCommand().run(_args())


def test_the_project_s_databases_are_brought_up(monkeypatch: pytest.MonkeyPatch):
    prepared: list[Path] = []
    monkeypatch.setattr(DevDatabase, "prepare", lambda self: prepared.append(self.root))

    DevCommand._check_database(Path("/work/acme"))

    assert prepared == [Path("/work/acme")]


def test_it_serves_the_project_then_stops_everything(project: DevProject, served, monkeypatch: pytest.MonkeyPatch):
    built, platform, opened = served
    monkeypatch.setattr(DevProject, "extensions", lambda self: [])

    DevCommand().run(_args("weather.OpenMeteo"))

    (spec,) = built
    assert (spec.port, spec.parent, spec.targets) == (3100, os.getpid(), ["weather.OpenMeteo"])
    assert (spec.root, spec.files) == (str(project.root), [])
    assert spec.sign_in.organisation == "Weather"
    assert opened == [spec.sign_in.link(3100)]
    platform.start.assert_called_once_with()
    platform.stop.assert_called_once_with()


def test_an_extension_ui_is_served_from_its_vite_server(
    project: DevProject, served, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    built, _, _ = served
    (tmp_path / "ui").mkdir()
    (tmp_path / "ui" / "package.json").write_text("{}")
    held = [HeldExtension("acme", "acme_interloper", tmp_path, declares_ui=True)]
    monkeypatch.setattr(DevProject, "extensions", lambda self: held)
    vite = mock.Mock(key="acme", entry="http://127.0.0.1:5173/src/index.ts")
    made: list[tuple[str, Path, bool, object]] = []

    def make_vite(key: str, directory: Path, pnpm: bool, sdk: object) -> mock.Mock:
        made.append((key, directory, pnpm, sdk))
        return vite

    monkeypatch.setattr(base_module, "ViteServer", make_vite)
    sdk = mock.Mock()
    monkeypatch.setattr(DevProject, "sdk", property(lambda self: sdk))

    DevCommand().run(_args())

    (spec,) = built
    assert spec.ui_entries == {"acme": "http://127.0.0.1:5173/src/index.ts"}
    assert made == [("acme", tmp_path / "ui", False, sdk)]
    vite.start.assert_called_once_with()
    vite.stop.assert_called_once_with()


def test_a_platform_that_fails_first_opens_the_browser_once_it_starts(
    project: DevProject, served, monkeypatch: pytest.MonkeyPatch
):
    _, platform, opened = served
    monkeypatch.setattr(DevProject, "extensions", lambda self: [])
    platform.wait_ready.side_effect = [False, True, True]
    edit = {(1, str(project.root / "weather.py"))}
    monkeypatch.setattr(base_module, "watch", lambda *args, **kwargs: iter([edit, edit]))

    DevCommand().run(_args())

    assert len(opened) == 1
    assert platform.restart.call_count == 2


def test_a_termination_signal_takes_the_ctrl_c_path():
    with pytest.raises(KeyboardInterrupt):
        DevCommand._interrupt(signal.SIGTERM, None)


def test_the_command_takes_targets_a_port_no_browser_and_verbose():
    parser = argparse.ArgumentParser()
    DevCommand().add_arguments(parser)

    args = parser.parse_args(["weather.OpenMeteo", "--port", "3100", "--no-browser", "-v"])

    assert (args.targets, args.port, args.no_browser, args.verbose) == (["weather.OpenMeteo"], 3100, True, True)


def test_ctrl_c_stops_everything(project: DevProject, served, monkeypatch: pytest.MonkeyPatch, caplog):
    _, platform, _ = served
    monkeypatch.setattr(DevProject, "extensions", lambda self: [])
    platform.start.side_effect = KeyboardInterrupt
    caplog.set_level(logging.INFO, logger="interloper_app")

    DevCommand().run(_args())

    assert "Stopping" in caplog.messages
    platform.stop.assert_called_once_with()


def test_the_ready_line_is_the_platform_s_and_dev_prints_nothing_of_its_own(
    project: DevProject, served, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    monkeypatch.setattr(DevProject, "extensions", lambda self: [])

    DevCommand().run(_args())

    assert capsys.readouterr().out == ""


def test_the_project_s_own_modules_log_at_info(project: DevProject, served, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(DevProject, "extensions", lambda self: [])
    configured: list[Path | None] = []
    monkeypatch.setattr(
        "interloper.cli.console.configure_console_logging",
        lambda *args, **kwargs: configured.append(kwargs.get("project")),
    )

    DevCommand().run(_args())

    assert configured == [project.root]


def test_verbose_reaches_the_platform(project: DevProject, served, monkeypatch: pytest.MonkeyPatch):
    built, _, _ = served
    monkeypatch.setattr(DevProject, "extensions", lambda self: [])

    DevCommand().run(_args(verbose=True))

    assert built[0].verbose is True


def test_an_edit_is_a_line_naming_the_files_and_a_failed_start_an_error(
    project: DevProject, served, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
):
    _, platform, _ = served
    monkeypatch.setattr(DevProject, "extensions", lambda self: [])
    platform.wait_ready.side_effect = [True, False]
    monkeypatch.setattr(base_module, "watch", lambda *args, **kwargs: iter([{(1, str(project.root / "weather.py"))}]))
    caplog.set_level(logging.INFO, logger="interloper_app")

    DevCommand().run(_args())

    lines = [(record.levelno, record.getMessage()) for record in caplog.records]
    assert (logging.INFO, "weather.py changed: restarting") in lines
    assert (logging.ERROR, "The platform did not start: fix the error above and save to restart.") in lines


def test_the_command_takes_run():
    parser = argparse.ArgumentParser()
    DevCommand().add_arguments(parser)

    assert parser.parse_args(["-f", "collection.yaml", "--run"]).run is True
    assert parser.parse_args(["-f", "collection.yaml"]).run is False


def test_run_without_files_or_targets_is_refused():
    with pytest.raises(SystemExit, match="--run fires the jobs that spec files or instances declare"):
        DevCommand().run(_args(run=True))


def test_run_reaches_the_platform(project: DevProject, served, monkeypatch: pytest.MonkeyPatch):
    built, _, _ = served
    monkeypatch.setattr(DevProject, "extensions", lambda self: [])
    (project.root / "collection.yaml").write_text("key: demo_source\n")
    monkeypatch.chdir(project.root)

    DevCommand().run(_args(files=["collection.yaml"], run=True))

    assert built[0].run is True


def test_a_missing_spec_file_is_refused_by_name(tmp_path: Path):
    with pytest.raises(SystemExit, match="no such spec file"):
        DevCommand().run(_args(files=[str(tmp_path / "missing.yaml")]))


def test_spec_files_reach_the_platform_absolute(project: DevProject, served, monkeypatch: pytest.MonkeyPatch):
    built, _, _ = served
    monkeypatch.setattr(DevProject, "extensions", lambda self: [])
    spec_file = project.root / "collection.yaml"
    spec_file.write_text("key: demo_source\n")
    monkeypatch.chdir(project.root)

    DevCommand().run(_args(files=["collection.yaml"]))

    assert built[0].files == [str(spec_file.resolve())]


def test_the_repository_serves_the_app_from_nuxt_in_front_of_the_api(
    project: DevProject, served, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    built, _, opened = served
    monkeypatch.setattr(DevProject, "extensions", lambda self: [])
    monkeypatch.setattr(DevProject, "app_source", property(lambda self: tmp_path / "app"))
    monkeypatch.setattr(base_module.Port, "free", classmethod(lambda cls: cls(45678)))
    nuxt = mock.Mock(running=True)
    made: list[dict[str, object]] = []

    def make_nuxt(directory: Path, **kwargs: object) -> mock.Mock:
        made.append({"directory": directory, **kwargs})
        return nuxt

    monkeypatch.setattr(base_module, "NuxtServer", make_nuxt)

    DevCommand().run(_args())

    (spec,) = built
    assert (spec.port, spec.spa, spec.public_url) == (45678, False, "http://127.0.0.1:3100")
    assert made == [{"directory": tmp_path / "app", "port": Port(3100), "api_port": Port(45678), "ui_entries": {}}]
    assert opened == [spec.sign_in.link(3100)]
    nuxt.start.assert_called_once_with()
    nuxt.stop.assert_called_once_with()


def test_a_nuxt_server_that_stops_stops_dev(
    project: DevProject, served, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    _, platform, _ = served
    monkeypatch.setattr(DevProject, "extensions", lambda self: [])
    monkeypatch.setattr(DevProject, "app_source", property(lambda self: tmp_path / "app"))
    monkeypatch.setattr(base_module.Port, "free", classmethod(lambda cls: cls(45678)))
    nuxt = mock.Mock(running=False)
    monkeypatch.setattr(base_module, "NuxtServer", lambda directory, **kwargs: nuxt)
    monkeypatch.setattr(base_module, "watch", lambda *args, **kwargs: iter([set()]))

    with pytest.raises(SystemExit, match="Nuxt dev server stopped"):
        DevCommand().run(_args())
    platform.stop.assert_called_once_with()
    nuxt.stop.assert_called_once_with()


def test_a_ui_added_while_dev_runs_gets_its_vite_server(
    project: DevProject, served, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    built, platform, _ = served
    (tmp_path / "ui").mkdir()
    (tmp_path / "ui" / "package.json").write_text("{}")
    held: list[HeldExtension] = []
    monkeypatch.setattr(DevProject, "extensions", lambda self: list(held))
    started: list[mock.Mock] = []

    def make_vite(key: str, directory: Path, pnpm: bool, sdk: object) -> mock.Mock:
        started.append(mock.Mock(key=key, entry=f"http://127.0.0.1:5173/{key}.ts"))
        return started[-1]

    monkeypatch.setattr(base_module, "ViteServer", make_vite)
    manifest = {(1, str(project.root / "src" / "acme_interloper" / "extension.yaml"))}

    def watch(*args: object, **kwargs: object):
        held.append(HeldExtension("acme", "acme_interloper", tmp_path, declares_ui=True))
        yield manifest
        held.clear()
        yield manifest

    monkeypatch.setattr(base_module, "watch", watch)

    DevCommand().run(_args())

    (vite,) = started
    vite.start.assert_called_once_with()
    vite.stop.assert_called_once_with()
    assert built[0].ui_entries == {}
    assert platform.restart.call_count == 2


def test_a_ui_added_while_dev_runs_restarts_nuxt_with_its_entry(
    project: DevProject, served, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    (tmp_path / "ui").mkdir()
    (tmp_path / "ui" / "package.json").write_text("{}")
    held: list[HeldExtension] = []
    monkeypatch.setattr(DevProject, "extensions", lambda self: list(held))
    monkeypatch.setattr(DevProject, "app_source", property(lambda self: tmp_path / "app"))
    monkeypatch.setattr(base_module.Port, "free", classmethod(lambda cls: cls(45678)))
    nuxt = mock.Mock(running=True)
    monkeypatch.setattr(base_module, "NuxtServer", lambda directory, **kwargs: nuxt)
    vite = mock.Mock(key="acme", entry="http://127.0.0.1:5173/acme.ts")
    monkeypatch.setattr(base_module, "ViteServer", lambda key, directory, pnpm, sdk: vite)
    manifest = {(1, str(project.root / "src" / "acme_interloper" / "extension.yaml"))}

    def watch(*args: object, **kwargs: object):
        held.append(HeldExtension("acme", "acme_interloper", tmp_path, declares_ui=True))
        yield manifest

    monkeypatch.setattr(base_module, "watch", watch)

    DevCommand().run(_args())

    assert nuxt.ui_entries == {"acme": "http://127.0.0.1:5173/acme.ts"}
    assert nuxt.start.call_count == 2
    assert nuxt.stop.call_count == 2


def test_a_manifest_caught_mid_edit_leaves_the_uis_as_they_are(
    project: DevProject, served, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    built, _, _ = served
    (tmp_path / "ui").mkdir()
    (tmp_path / "ui" / "package.json").write_text("{}")
    held = [HeldExtension("acme", "acme_interloper", tmp_path, declares_ui=True)]
    unread: list[str] = []
    monkeypatch.setattr(DevProject, "extensions", lambda self: list(held))
    monkeypatch.setattr(DevProject, "unread", lambda self: list(unread))
    vite = mock.Mock(key="acme", entry="http://127.0.0.1:5173/acme.ts")
    monkeypatch.setattr(base_module, "ViteServer", lambda key, directory, pnpm, sdk: vite)
    manifest = {(1, str(project.root / "src" / "acme_interloper" / "extension.yaml"))}

    def watch(*args: object, **kwargs: object):
        held.clear()
        unread.append("acme_interloper")
        yield manifest

    monkeypatch.setattr(base_module, "watch", watch)

    DevCommand().run(_args())

    vite.start.assert_called_once_with()
    assert built[0].ui_entries == {"acme": "http://127.0.0.1:5173/acme.ts"}


def test_a_ui_that_fails_to_start_while_dev_runs_is_left_out(
    project: DevProject, served, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
):
    built, platform, _ = served
    (tmp_path / "ui").mkdir()
    (tmp_path / "ui" / "package.json").write_text("{}")
    held: list[HeldExtension] = []
    monkeypatch.setattr(DevProject, "extensions", lambda self: list(held))
    vite = mock.Mock(key="acme", entry="http://127.0.0.1:5173/acme.ts")
    vite.start.side_effect = SystemExit("`npm install` failed in ui.")
    monkeypatch.setattr(base_module, "ViteServer", lambda key, directory, pnpm, sdk: vite)
    manifest = {(1, str(project.root / "src" / "acme_interloper" / "extension.yaml"))}

    def watch(*args: object, **kwargs: object):
        held.append(HeldExtension("acme", "acme_interloper", tmp_path, declares_ui=True))
        yield manifest

    monkeypatch.setattr(base_module, "watch", watch)

    DevCommand().run(_args())

    assert any("`npm install` failed in ui." in message for message in caplog.messages)
    assert built[0].ui_entries == {}
    platform.restart.assert_called_once_with()
