"""Tests for ``interloper_app.dev.sdk``."""

from __future__ import annotations

import logging
from pathlib import Path

import pytest

from interloper_app.dev.process import ProcessGroup
from interloper_app.dev.sdk import CheckoutSdk


class _Group(ProcessGroup):
    """A process group that records what it runs, each command exiting with ``code``."""

    def __init__(self, code: int = 0, missing: bool = False) -> None:
        super().__init__()
        self.commands: list[list[str]] = []
        self.places: list[Path | None] = []
        self.outputs: list[str | None] = []
        self._code = code
        self._missing = missing

    def start(
        self,
        command: list[str],
        *,
        cwd: Path | None = None,
        stdin: bytes | None = None,
        environment: dict[str, str] | None = None,
        output: str | None = None,
    ) -> None:
        if self._missing:
            raise FileNotFoundError(command[0])
        self.commands.append(command)
        self.places.append(cwd)
        self.outputs.append(output)

    def wait(self) -> int:
        return self._code


@pytest.fixture
def checkout(tmp_path: Path) -> Path:
    """A checkout's app and SDK, the SDK's dependencies installed.

    Returns:
        The app's Nuxt source.
    """
    (tmp_path / "sdk" / "node_modules").mkdir(parents=True)
    (tmp_path / "sdk" / "package.json").write_text("{}")
    return tmp_path / "app"


class TestBeside:
    def test_the_sdk_is_the_app_s_sibling_packed_into_the_folder(self, checkout: Path, tmp_path: Path):
        sdk = CheckoutSdk.beside(checkout, tmp_path / "project" / ".interloper")

        assert sdk is not None
        assert (sdk.directory, sdk.tarball) == (
            checkout.parent / "sdk",
            tmp_path / "project" / ".interloper" / "interloper-ui.tgz",
        )

    def test_a_checkout_without_an_sdk_has_none(self, tmp_path: Path):
        assert CheckoutSdk.beside(tmp_path / "app", tmp_path / ".interloper") is None


class TestPack:
    def test_it_builds_and_packs_once_under_sdk(self, checkout: Path, tmp_path: Path, caplog):
        caplog.set_level(logging.INFO, logger="interloper_app")
        sdk = CheckoutSdk.beside(checkout, tmp_path / "project" / ".interloper")
        assert sdk is not None
        group = _Group()

        assert sdk.pack(group) == sdk.tarball
        assert sdk.pack(group) == sdk.tarball
        assert group.commands == [
            ["pnpm", "--loglevel", "warn", "run", "build"],
            ["pnpm", "--loglevel", "warn", "pack", "--out", str(sdk.tarball)],
        ]
        assert set(group.places) == {sdk.directory}
        assert set(group.outputs) == {"sdk"}
        assert sdk.tarball.parent.is_dir()
        assert caplog.messages == ["Building the checkout's @interloper/ui"]

    def test_a_checkout_never_installed_is_installed_first(self, checkout: Path, tmp_path: Path):
        (checkout.parent / "sdk" / "node_modules").rmdir()
        sdk = CheckoutSdk.beside(checkout, tmp_path / ".interloper")
        assert sdk is not None
        group = _Group()

        sdk.pack(group)

        assert [command[3:5] for command in group.commands] == [["install"], ["run", "build"], ["pack", "--out"]]

    def test_a_failed_build_stops_dev(self, checkout: Path, tmp_path: Path):
        sdk = CheckoutSdk.beside(checkout, tmp_path / ".interloper")
        assert sdk is not None

        with pytest.raises(SystemExit, match="`pnpm --loglevel warn run build` failed"):
            sdk.pack(_Group(code=1))

    def test_without_pnpm_it_says_so(self, checkout: Path, tmp_path: Path):
        sdk = CheckoutSdk.beside(checkout, tmp_path / ".interloper")
        assert sdk is not None

        with pytest.raises(SystemExit, match="needs pnpm, which was not found"):
            sdk.pack(_Group(missing=True))
