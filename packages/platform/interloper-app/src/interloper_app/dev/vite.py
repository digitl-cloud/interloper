"""The Vite dev server of a held extension UI, which the page imports the UI from while ``dev`` runs.

The server outlives the platform's restarts: a ``.vue`` or stylesheet edit is
Vite's to apply, a Python edit is the platform's. A UI that installs with npm
builds against the SDK of the checkout ``dev`` serves the app from, installed
over the release without saving it (`CheckoutSdk`); run without a checkout, it
gets the release back.
"""

from __future__ import annotations

import json
import logging
import shutil
import time
from pathlib import Path

from interloper_app.dev.port import Port
from interloper_app.dev.process import ProcessGroup
from interloper_app.dev.sdk import CheckoutSdk

logger = logging.getLogger(__name__)


class ViteServer:
    """One extension UI's Vite dev server, on a free port of ``127.0.0.1``, until stopped.

    Attributes:
        key: The extension's key, which the API lists the UI under.
        directory: The UI's source, holding its ``package.json``.
        pnpm: Whether the UI belongs to a pnpm workspace; npm runs it otherwise.
        sdk: The checkout's SDK it installs over the release, or ``None``.
        port: The port it serves on, picked when it starts.
    """

    def __init__(self, key: str, directory: Path, *, pnpm: bool, sdk: CheckoutSdk | None = None) -> None:
        """Prepare the server; nothing starts until `start`.

        Args:
            key: The extension's key.
            directory: The UI's source.
            pnpm: Whether to install and run it with pnpm rather than npm.
            sdk: The checkout's SDK to install over the release, for a UI
                installing with npm; ``None`` installs the release.
        """
        self.key = key
        self.directory = directory
        self.pnpm = pnpm
        self.sdk = sdk
        self.port = Port(0)
        self._group = ProcessGroup()

    @property
    def origin(self) -> str:
        """The server's origin, which the page's import map names its shared modules under.

        Returns:
            ``http://127.0.0.1:<port>``.
        """
        return self.port.origin

    @property
    def entry(self) -> str:
        """The UI's entry module on the server, which the API lists instead of a bundle.

        Returns:
            The URL of ``src/index.ts``, the entry ``interloper extension add ui`` writes.
        """
        return f"{self.origin}/src/index.ts"

    def install_command(self) -> list[str]:
        """Spell the command installing the UI's dependencies.

        Returns:
            ``pnpm install`` inside a pnpm workspace, ``npm install`` otherwise,
            either saying only its warnings.
        """
        if self.pnpm:
            return ["pnpm", "--loglevel", "warn", "install"]
        return ["npm", "install", "--no-audit", "--no-fund", "--loglevel", "warn"]

    def command(self) -> list[str]:
        """Spell the command running the server.

        It keeps the terminal's history (``--clearScreen false``), says
        only warnings and errors, and fails rather than move when its port is
        taken.

        Returns:
            The command, Vite run through the UI's own package manager.
        """
        runner = ["pnpm", "exec"] if self.pnpm else ["npm", "exec", "--no", "--"]
        return [
            *runner,
            "vite",
            "--host",
            Port.HOST,
            "--port",
            str(self.port.number),
            "--strictPort",
            "--clearScreen",
            "false",
            "--logLevel",
            "warn",
        ]

    def start(self, timeout: float = 60.0) -> None:
        """Install the dependencies the UI lacks, start the server and wait until it answers.

        Args:
            timeout: Seconds to wait for the server.

        Raises:
            SystemExit: When Node is missing, the install fails, or the server
                exits or stays silent past the timeout.
        """
        self._install()
        self.port = Port.free()
        self._start(self.command())
        deadline = time.monotonic() + timeout
        while not self.port.answers:
            if not self._group.running or time.monotonic() > deadline:
                self.stop()
                raise SystemExit(f"The {self.key} UI's Vite dev server did not start (see its output above).")
            time.sleep(0.2)

    def stop(self) -> None:
        """Stop the server, or the install still running, and everything either started."""
        self._group.stop(timeout=5.0)

    # -- Internals -------------------------------------------------------------

    def _install(self) -> None:
        """Install the dependencies when missing, the SDK this ``dev`` builds against included.

        With a checkout's SDK, the install runs on every start, since the
        SDK is built afresh; without one, an SDK left by such a run is
        removed first, so the install puts the release back. Neither saves
        anything: ``package.json`` and the lockfile stay as they are, or
        absent.

        Raises:
            SystemExit: When the install fails.
        """
        if self.sdk is not None:
            tarball = self.sdk.pack(self._group)
            logger.info("Installing the checkout's %s into the %s UI", CheckoutSdk.PACKAGE, self.key)
            command = [*self.install_command(), "--no-save", str(tarball)]
        elif self._packed_sdk is not None:
            logger.info("Putting the released %s back into the %s UI", CheckoutSdk.PACKAGE, self.key)
            shutil.rmtree(self._packed_sdk)
            command = [*self.install_command(), "--no-save"]
        elif not (self.directory / "node_modules").is_dir():
            logger.info("Installing the %s UI's dependencies (%s install)", self.key, "pnpm" if self.pnpm else "npm")
            command = self.install_command()
        else:
            return
        self._start(command)
        if self._group.wait() != 0:
            raise SystemExit(f"`{' '.join(command)}` failed in {self.directory}.")

    @property
    def _packed_sdk(self) -> Path | None:
        """The SDK installed from a checkout's tarball, as npm's record of the installed tree says.

        Returns:
            Its folder in ``node_modules``, or ``None`` when the installed SDK
            is a release or none is installed.
        """
        try:
            installed = json.loads((self.directory / "node_modules" / ".package-lock.json").read_text())
        except (OSError, ValueError):
            return None
        location = f"node_modules/{CheckoutSdk.PACKAGE}"
        resolved = installed.get("packages", {}).get(location, {}).get("resolved") or ""
        if resolved.startswith("file:") and resolved.endswith(CheckoutSdk.TARBALL):
            return self.directory / location
        return None

    def _start(self, command: list[str]) -> None:
        """Start a package manager command in the UI's directory.

        Args:
            command: The command.

        Raises:
            SystemExit: When its program is not installed.
        """
        try:
            self._group.start(command, cwd=self.directory, output="vite")
        except FileNotFoundError as error:
            raise SystemExit(f"The {self.key} UI needs Node.js: {command[0]} was not found.") from error
