"""The ``@interloper/ui`` of the platform checkout ``dev`` serves the app from, packed for extension UIs.

An extension's UI installs the SDK from npm, the release. Run against a
checkout, ``dev`` builds the checkout's SDK and packs it as npm publishes it,
once, and each UI that installs with npm installs that tarball over the
release without saving it, so no tracked file changes (`ViteServer`).
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import ClassVar

from interloper_app.dev.process import ProcessGroup

logger = logging.getLogger(__name__)


class CheckoutSdk:
    """A platform checkout's ``@interloper/ui``, built and packed the first time a UI installs it.

    Attributes:
        directory: The SDK's source in the checkout.
        tarball: Where it is packed.
    """

    PACKAGE: ClassVar[str] = "@interloper/ui"
    TARBALL: ClassVar[str] = "interloper-ui.tgz"

    def __init__(self, directory: Path, tarball: Path) -> None:
        """Name the SDK and its tarball; nothing is built until `pack`.

        Args:
            directory: The SDK's source, holding its ``package.json``.
            tarball: Where it is packed.
        """
        self.directory = directory
        self.tarball = tarball
        self._packed = False

    @classmethod
    def beside(cls, app_source: Path, folder: Path) -> CheckoutSdk | None:
        """Find the SDK beside the checkout's app, to be packed into a folder.

        Args:
            app_source: The checkout's Nuxt source, whose sibling ``sdk/`` holds the SDK.
            folder: Where the tarball goes, the project's own state folder.

        Returns:
            The SDK, or ``None`` when the checkout has none.
        """
        directory = app_source.parent / "sdk"
        if not (directory / "package.json").is_file():
            return None
        return cls(directory, folder / cls.TARBALL)

    def pack(self, group: ProcessGroup) -> Path:
        """Build the SDK and pack it as npm publishes it, the first time; then name the same tarball.

        The build reads the app's prepared ``.nuxt/``, which the checkout's
        install prepares, so a checkout never installed is installed first.

        Args:
            group: The group the commands run in, so that stopping the UI
                waiting for the SDK stops its build too.

        Returns:
            The tarball.
        """
        if not self._packed:
            logger.info("Building the checkout's %s", self.PACKAGE)
            if not (self.directory / "node_modules").is_dir():
                self._run(group, "install")
            self._run(group, "run", "build")
            self.tarball.parent.mkdir(parents=True, exist_ok=True)
            self._run(group, "pack", "--out", str(self.tarball))
            self._packed = True
        return self.tarball

    # -- Internals -------------------------------------------------------------

    def _run(self, group: ProcessGroup, *arguments: str) -> None:
        """Run a pnpm command in the SDK's directory and wait for it, its output logged under ``sdk``.

        Args:
            group: The group it runs in.
            *arguments: pnpm's arguments.

        Raises:
            SystemExit: When pnpm is missing or the command fails.
        """
        command = ["pnpm", "--loglevel", "warn", *arguments]
        try:
            group.start(command, cwd=self.directory, output="sdk")
        except FileNotFoundError as error:
            raise SystemExit(f"Building the checkout's {self.PACKAGE} needs pnpm, which was not found.") from error
        if group.wait() != 0:
            raise SystemExit(f"`{' '.join(command)}` failed in {self.directory}.")
