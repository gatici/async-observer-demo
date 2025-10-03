# Copyright 2025
# License-Identifier: Apache-2.0
from __future__ import annotations
import json
import logging
import os
import time
from pathlib import Path
from typing import Any, Dict

from ops.charm import CharmBase, ActionEvent
from ops.framework import StoredState
from ops.main import main
from ops.model import ActiveStatus, MaintenanceStatus

from backup.observer_manager import ObserverManager
from backup.backup_restore_manager import BackupRestoreManager, JobArgs

logger = logging.getLogger(__name__)


class AsyncObserverDemoCharm(CharmBase):
    _stored = StoredState()

    def __init__(self, *args):
        super().__init__(*args)
        self._stored.set_default(
            pid_async_observer=0,
        )
        self.observer = ObserverManager(self)
        self.manager = BackupRestoreManager(self.app.name)

        self.framework.observe(self.on.install, self._on_install)
        self.framework.observe(self.on.stop, self._on_stop)

        self.framework.observe(self.on.backup_action, self._on_backup)
        self.framework.observe(self.on.restore_action, self._on_restore)
        self.framework.observe(self.on.list_backups_action, self._on_list_backups)

    def _on_install(self, _):
        self.unit.status = ActiveStatus("installed")

    def _on_stop(self, _):
        self.observer.stop()

    def _write_control_file(self, job_id: str, kind: str, ref: Dict[str, Any], started_at: float, duration_sec: int):
        jobs_dir = Path(f"/var/lib/{self.app.name}/jobs")
        jobs_dir.mkdir(parents=True, exist_ok=True)
        ctl = {
            "id": job_id,
            "kind": kind,
            "pid": int(ref.get("pid", -1)),
            "result_file": ref.get("result_file", ""),
            "started_at": float(started_at),
            "duration_sec": int(duration_sec),
        }
        tmp = jobs_dir / f"{job_id}.ctl.json.tmp"
        out = jobs_dir / f"{job_id}.ctl.json"
        tmp.write_text(json.dumps(ctl), encoding="utf-8")
        os.replace(tmp, out)

    def _on_backup(self, event: ActionEvent):
        label = event.params.get("label", "manual")
        args = JobArgs(duration_sec=20)
        job_id, ref = self.manager.start_backup(args, label=label)
        self._write_control_file(job_id, "backup", ref, time.time(), args.duration_sec)
        self.observer.ensure_running(
            interval_sec=10,
            ttl_sec=10,
            extra_args=[
                "--retention-days", "3",
                "--cleanup-every", str(12 * 3600), # 12 hours
                "--keep-last", "50",
            ],
        )
        self.unit.status = MaintenanceStatus("backup (queued)")
        logger.info("[action] backup uuid=%s label=%s job_id=%s",
                    os.environ.get("JUJU_ACTION_UUID", "-"), label, job_id)
        event.set_results({"job": {"id": job_id, "kind": "backup", "state": "queued"}})

    def _on_restore(self, event: ActionEvent):
        snapshot_id = event.params.get("snapshot-id")
        if not snapshot_id:
            event.fail("snapshot-id is required")
            return
        args = JobArgs(duration_sec=20)
        job_id, ref = self.manager.start_restore(args, snapshot_id=snapshot_id)
        self._write_control_file(job_id, "restore", ref, time.time(), args.duration_sec)
        self.observer.ensure_running(interval_sec=10, ttl_sec=10)
        self.unit.status = MaintenanceStatus("restore (queued)")
        logger.info("[action] restore uuid=%s snapshot_id=%s job_id=%s",
                    os.environ.get("JUJU_ACTION_UUID", "-"), snapshot_id, job_id)
        event.set_results({"job": {"id": job_id, "kind": "restore", "state": "queued"}})

    def _on_list_backups(self, event: ActionEvent):
        snapshots = self.manager.list_snapshots()
        event.set_results({"backups": json.dumps(snapshots)})


if __name__ == "__main__":
    main(AsyncObserverDemoCharm)
