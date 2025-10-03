# Copyright 2025
# License-Identifier: Apache-2.0

"""Dummy backup/restore engine used to exercise the observer."""

from __future__ import annotations

import os
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Any, Tuple, List


@dataclass
class JobArgs:
    """Arguments that parameterize the dummy async job.

    Attributes:
        duration_sec: Simulated job runtime in seconds.
        result_text: Optional free-form text to store in the result file.
        fail: If True, the spawned job exits with rc=1 instead of rc=0.
    """
    duration_sec: int = 20
    result_text: str | None = None
    fail: bool = False


class BackupRestoreManager:
    """Spawn detached dummy workers for backup/restore and return job references.
    Args:
        app_name: Application name used to derive the jobs directory path.
    """

    def __init__(self, app_name: str):
        self.app_name = app_name
        self._job_dir = Path(f"/var/lib/{self.app_name}/jobs")
        self._job_dir.mkdir(parents=True, exist_ok=True)

    def start_backup(self, args: JobArgs, label: str) -> Tuple[str, Dict[str, Any]]:
        """Start a dummy backup job."""
        job_id = f"dummy-backup-{int(time.time())}-{(label or "manual").replace(" ", "_")}"
        pid, rf = self._spawn(job_id, args, args.result_text or f"backup:{label}:ok")
        return job_id, {"type": "pid", "pid": pid, "result_file": rf}

    def start_restore(self, args: JobArgs, snapshot_id: str) -> Tuple[str, Dict[str, Any]]:
        """Start a dummy restore job."""
        job_id = f"dummy-restore-{int(time.time())}-{snapshot_id}"
        pid, rf = self._spawn(job_id, args, args.result_text or f"restore:{snapshot_id}:ok")
        return job_id, {"type": "pid", "pid": pid, "result_file": rf}

    def list_snapshots(self) -> List[Dict[str, Any]]:
        """Return a static list of dummy snapshot metadata."""
        return [
            {"id": "snap-2025-10-02-0100", "label": "daily", "ts": "2025-10-02T01:00:00Z"},
            {"id": "snap-2025-10-01-0100", "label": "daily", "ts": "2025-10-01T01:00:00Z"},
            {"id": "snap-2025-09-30-0100", "label": "daily", "ts": "2025-09-30T01:00:00Z"},
        ]

    def _spawn(self, job_id: str, args: JobArgs, result_text: str) -> Tuple[int, str]:
        """Spawn the detached worker that writes the terminal result file.

        Args:
            job_id: Identifier used for filenames and payload.
            args: Job parameters (duration, result override, fail flag).
            result_text: Text to include under "result" in the JSON output.

        Returns:
            Tuple[int, str]: (pid, result_file_path) of the spawned process.
        """
        result_file = str((self._job_dir / f"{job_id}.json").resolve())
        rc = 1 if args.fail else 0
        duration = int(args.duration_sec)

        # Inline program executed by a fresh Python interpreter to simulate async work
        code = f"""
import asyncio, json, time, os, pathlib, sys
async def main():
    await asyncio.sleep({duration})
    p = pathlib.Path({result_file!r})
    p.parent.mkdir(parents=True, exist_ok=True)
    payload = {{
        "job_id": {job_id!r},
        "rc": {rc},
        "result": {result_text!r},
        "finished_at": time.time(),
    }}
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload), encoding="utf-8")
    os.replace(tmp, p)
    raise SystemExit({rc})
asyncio.run(main())
"""
        env = os.environ.copy()
        # Drop JUJU_CONTEXT_ID so the subprocess is not treated as in-hook
        env.pop("JUJU_CONTEXT_ID", None)

        proc = subprocess.Popen(
            ["/usr/bin/python3", "-c", code],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            close_fds=True,
            env=env,
        )
        return proc.pid, result_file
