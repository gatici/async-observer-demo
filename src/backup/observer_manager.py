# Copyright 2025
# License-Identifier: Apache-2.0
"""Observer Manager."""

from __future__ import annotations

import logging
import os
import signal
import subprocess
from pathlib import Path
from typing import Iterable, Optional

LOG = logging.getLogger(__name__)


class ObserverManager:
    """Start/stop the external observer (scripts/observe.py) and avoid duplicates.

    Attributes:
        charm: The parent charm instance; used for paths, unit name, and stored state.
        _log_file: Local file path where the observer's stdout/stderr is appended.
    """

    def __init__(self, charm):
        """Initialize the manager.

        Args:
            charm: The parent charm instance (must provide unit, app,
                ``charm_dir`` and a ``_stored`` attribute).
        """
        self.charm = charm
        self._log_file = "/var/log/observer.log"

    # -------- internals ------

    def _jobs_dir(self) -> str:
        """Return the absolute job directory path for this application.
        Returns:
            str: Filesystem path to the jobs directory.
        """
        return f"/var/lib/{self.charm.app.name}/jobs"

    def _script_path(self) -> Path:
        """Return the absolute path to the observer script.

        Returns:
            Path: Path to scripts/observe.py inside the charm payload.
        """
        return Path(self.charm.charm_dir) / "scripts" / "observe.py"

    def _lockfile_for_unit(self) -> Path:
        """Return the lockfile path used by the observer for singleton behavior.

        Returns:
            Path: Path to a per-unit lockfile under /var/run.
        """
        safe = f"{self.charm.unit.name}".replace("/", "-").replace("unit-", "")
        return Path(f"/var/run/observer-{safe}.pid")

    def _alive(self, pid: int) -> bool:
        """Check if a process with the given PID is alive.

        Args:
            pid: Process ID to probe.

        Returns:
            bool: True if the PID is >0 and a signal 0 succeeds; otherwise False.
        """
        if not pid or pid <= 0:
            return False
        try:
            os.kill(pid, 0)
            return True
        except OSError:
            return False

    def _stored_pid(self) -> int:
        """Fetch the stored observer PID from charm state.

        Returns:
            int: PID value or 0 when unset.
        """
        return int(getattr(self.charm._stored, "pid_async_observer", 0) or 0)

    def _set_stored_pid(self, pid: int) -> None:
        """Persist the observer PID to charm state.

        Args:
            pid: Process ID to store (use 0 to clear).
        """
        self.charm._stored.pid_async_observer = int(pid)

    # -------- public API ----------

    def ensure_running(
        self,
        interval_sec: int = 10,
        ttl_sec: int = 10,
        *,
        retention_days: int = 3,
        cleanup_every: int = 6 * 3600,
        keep_last: int = 50,
        extra_args: Optional[Iterable[str]] = None,
    ) -> None:
        """Ensure the out-of-process observer is running; spawn if needed.
        Args:
            interval_sec: Loop interval used by observe.py for polling cycles.
            ttl_sec: Seconds to keep a terminal status message before clearing to
                active/idle.
            retention_days: Delete terminal job artifacts older than N days
            cleanup_every: Frequency (seconds) between cleanup passes
            keep_last: Always retain the most recent K terminal jobs.
            extra_args: Optional extra CLI args to append to the observer invocation.

        Returns:
            None

        """
        pid = self._stored_pid()
        if self._alive(pid):
            return

        lf = self._lockfile_for_unit()
        try:
            if lf.exists():
                other = int((lf.read_text() or "0").strip())
                if self._alive(other):
                    self._set_stored_pid(other)
                    return
        except Exception:
            # Non-fatal; we will try to spawn
            pass

        env = os.environ.copy()
        env.pop("JUJU_CONTEXT_ID", None)  # allow juju-exec outside hook context
        jobs_dir = Path(self._jobs_dir())
        script = self._script_path()
        jobs_dir.mkdir(parents=True, exist_ok=True)

        if not script.is_file():
            LOG.error("observer script missing: %s", script)
            return

        argv = [
            "/usr/bin/python3",
            str(script),
            "--unit", self.charm.unit.name,
            "--jobs-dir", str(jobs_dir),
            "--interval", str(interval_sec),
            "--ttl", str(ttl_sec),
            "--retention-days", str(retention_days),
            "--cleanup-every", str(max(60, int(cleanup_every))),
            "--keep-last", str(max(0, int(keep_last))),
        ]
        if extra_args:
            argv.extend(list(extra_args))

        try:
            proc = subprocess.Popen(
                argv,
                start_new_session=True,
                close_fds=True,
                stdout=open(self._log_file, "a"),
                stderr=subprocess.STDOUT,
                env=env,
            )
        except Exception as e:
            LOG.exception("failed to start observer: %r", e)
            return

        self._set_stored_pid(proc.pid)
        LOG.info("observer started pid=%s argv=%s", proc.pid, " ".join(argv))

    def stop(self) -> None:
        """Stop the observer if alive.

        Returns:
            None
        """
        pid = self._stored_pid()
        if not self._alive(pid):
            self._set_stored_pid(0)
            return
        try:
            # Kill the process group if we created one
            pgid = os.getpgid(pid)
            if pgid > 0:
                os.killpg(pgid, signal.SIGTERM)
            else:
                os.kill(pid, signal.SIGTERM)
        except Exception:
            # Fall back to direct kill if group kill fails
            try:
                os.kill(pid, signal.SIGTERM)
            except Exception:
                pass
        finally:
            self._set_stored_pid(0)
            LOG.info("observer stopped pid=%s", pid)

    def is_running(self) -> bool:
        """Probe whether the observer process is currently alive.

        Returns:
            bool: True if the stored PID corresponds to a living process else False
        """
        return self._alive(self._stored_pid())
