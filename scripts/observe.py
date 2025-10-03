# Copyright 2025
# License-Identifier: Apache-2.0
#!/usr/bin/env python3
"""
Observer daemon for asynchronous backup/restore jobs."""

import argparse
import glob
import json
import os
import shutil
import subprocess
import time
from typing import Dict, Any, List, Optional
from pathlib import Path

# Local fallback log for when juju-exec is unavailable or fails
LOG_FALLBACK = "/var/log/observer.log"

# Resolve juju-exec binary location
JUJU_EXEC = "/usr/bin/juju-exec" if Path("/usr/bin/juju-exec").exists() else (shutil.which("juju-exec") or "juju-exec")


def _local_log(msg: str) -> None:
    """Append a diagnostic line to a local logfile with best effort.

    Args:
        msg: Line to append (a timestamp is added automatically).
    """
    try:
        Path(LOG_FALLBACK).parent.mkdir(parents=True, exist_ok=True)
        with open(LOG_FALLBACK, "a", encoding="utf-8") as fh:
            fh.write(f"{time.strftime('%F %T')} {msg}\n")
    except Exception:
        pass


def _norm_unit(u: str) -> str:
    """Normalize a unit name for juju-exec -u."""
    return u if u.startswith("unit-") else f"unit-{u.replace('/', '-')}" if "/" in u else u


def _run(cmd: list[str]) -> int:
    """Run a command and return its exit code.

    Args:
        cmd: Full argv vector to execute.

    Returns:
        int: Process return code (0 on success).
    """
    res = subprocess.run(cmd, check=False, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    if res.returncode != 0:
        _local_log(f"CMD_FAIL rc={res.returncode} cmd={' '.join(cmd)} err={res.stderr.decode('utf-8','ignore')}")
    return res.returncode


def juju_status_set(unit: str, status: str, message: str) -> None:
    """Set the Juju unit's workload status.

    Args:
        unit: Unit in 'app/N' or 'unit-app-N' form.
        status: A valid Juju status
        message: Short human-readable message for juju status.
    """
    _run([JUJU_EXEC, "-u", _norm_unit(unit), "status-set", status, message])


def juju_log(unit: str, msg: str, level: str | None = None) -> None:
    """Emit a log line to juju debug-log for a specific unit.

    Args:
        unit: Unit in unit-app-N form.
        msg: Log line (single string).
        level: Optional log level. If None,
            the default juju-log level is used.
    """
    cmd = [JUJU_EXEC, "-u", _norm_unit(unit), "juju-log"]
    if level:
        cmd += ["-l", level]
    cmd += [msg]
    _run(cmd)


def pid_alive(pid: int) -> bool:
    """Check best-effort whether a PID is alive.

    Args:
        pid: Process ID to probe.

    Returns:
        bool: True if PID > 0 and a null signal is accepted, False otherwise.
    """
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def load_ctl(path: Path) -> Optional[Dict[str, Any]]:
    """Load a JSON control file.

    Args:
        path: Path to *.ctl.json file.

    Returns:
        Optional[Dict[str, Any]]: Dict parsed from JSON or None on error.
    """
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def save_ctl(path: Path, payload: Dict[str, Any]) -> None:
    """Atomically write a JSON control file (via .tmp rename).

    Args:
        path: Target control file path (e.g., job-id.ctl.json).
        payload: JSON-serializable dictionary to write.
    """
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload), encoding="utf-8")
    os.replace(tmp, path)


def pick_display_job(
    running: List[Dict[str, Any]],
    finished: List[Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    """Choose a single job to represent in juju status.
    Args:
        running: Jobs currently running (dicts with keys including kind, started_at).
        finished: Terminal jobs (dicts with keys including kind, started_at).

    Returns:
        Optional[Dict[str, Any]]: A single job dict to display, or None if no jobs exist.
    """
    if not running and not finished:
        return None
    running_sorted = sorted(running, key=lambda j: float(j.get("started_at", 0.0)), reverse=True)
    finished_sorted = sorted(finished, key=lambda j: float(j.get("started_at", 0.0)), reverse=True)
    for j in running_sorted:
        if j.get("kind") == "restore":
            return j
    for j in running_sorted:
        if j.get("kind") == "backup":
            return j
    for j in finished_sorted:
        if j.get("kind") == "restore":
            return j
    for j in finished_sorted:
        if j.get("kind") == "backup":
            return j
    return None


def log_transition(unit: str, job_id: str, kind: str, terminal_state: str, result_text: str | None) -> None:
    """Emit one INFO line to juju debug-log for a newly terminal job."""
    text = f"[observer] {kind} id={job_id} {terminal_state}"
    if result_text:
        text += f" result={result_text!r}"
    juju_log(unit, text)
    _local_log(f"EMIT {text}")


def observe_cycle(unit: str, jobs_dir: Path, ttl_sec: int) -> None:
    """Perform one observation pass over control/result files.

    Args:
        unit: Unit name for juju-exec.
        jobs_dir: Directory containing job control files (*.ctl.json) and result files.
        ttl_sec: Seconds to keep a terminal message before clearing to "active idle".
    """
    running: List[Dict[str, Any]] = []
    finished: List[Dict[str, Any]] = []

    for ctl_path_str in glob.glob(str(jobs_dir / "*.ctl.json")):
        ctl_path = Path(ctl_path_str)
        ctl = load_ctl(ctl_path)
        if not ctl:
            continue

        job_id = ctl.get("id") or ctl_path.stem.replace(".ctl", "")
        kind = ctl.get("kind") or "backup"
        pid = int(ctl.get("pid", -1))
        result_file = Path(ctl.get("result_file", ""))
        started_at = float(ctl.get("started_at", 0.0))
        duration = int(ctl.get("duration_sec", 20))
        terminal_state = ctl.get("terminal_state")

        view = {
            "id": job_id, "kind": kind, "started_at": started_at,
            "duration_sec": duration, "state": "", "phase": "", "ctl_path": str(ctl_path),
        }

        if terminal_state:
            view["state"] = terminal_state
            view["phase"] = "done"
            finished.append(view)
            continue

        if pid_alive(pid):
            view["state"] = "running"
            running.append(view)
            continue

        # PID not alive
        result_text = None
        if result_file.exists():
            try:
                payload = json.loads(result_file.read_text(encoding="utf-8"))
                rc = int(payload.get("rc", 1))
                result_text = payload.get("result", "")
                terminal_state = "succeeded" if rc == 0 else "failed"
            except Exception:
                terminal_state = "failed"
                result_text = "invalid result file"
        else:
            terminal_state = "failed"
            result_text = "no result file"

        ctl["terminal_state"] = terminal_state
        ctl["done_at"] = time.time()
        save_ctl(ctl_path, ctl)

        log_transition(unit, job_id, kind, terminal_state, result_text)

        view["state"] = terminal_state
        view["phase"] = "done"
        finished.append(view)

    display = pick_display_job(running, finished)

    if display and display["state"] in {"succeeded", "failed"}:
        ctl = load_ctl(Path(display["ctl_path"]))
        done_at = float((ctl or {}).get("done_at", 0.0) or 0.0)
        if done_at and time.time() - done_at >= ttl_sec:
            juju_status_set(unit, "active", "idle")
            return

    if not display:
        juju_status_set(unit, "active", "idle")
        return

    kind = display["kind"]
    state = display["state"]
    phase = display.get("phase") or "running"

    if state in {"succeeded", "failed"}:
        juju_status_set(unit, "active", f"{kind} {state}")
    else:
        juju_status_set(unit, "maintenance", f"{kind} ({phase})")


def _lockfile_for_unit(unit: str) -> Path:
    """Compute the lockfile path used to guarantee one observer per unit.

    Args:
        unit: Unit name.

    Returns:
        Path: Path to the PID/lock file under /var/run/.
    """
    safe = _norm_unit(unit).replace("/", "-").replace("unit-", "")
    return Path(f"/var/run/observer-{safe}.pid")


def _ensure_singleton(unit: str) -> None:
    """Ensure only one observer instance is running per unit.

    If a lockfile exists and its PID is alive, the process exits immediately.
    Otherwise, the current PID is written to the lockfile.

    Args:
        unit: Unit name for which we want a single observer instance.
    """
    lf = _lockfile_for_unit(unit)
    try:
        if lf.exists():
            old = int(lf.read_text().strip() or "0")
            if pid_alive(old):
                _local_log(f"singleton: already running pid={old}")
                raise SystemExit(0)
        lf.parent.mkdir(parents=True, exist_ok=True)
        lf.write_text(str(os.getpid()))
    except Exception as e:
        _local_log(f"singleton error: {e}")


def _safe_unlink(p: Path) -> bool:
    """Unlink a file best-effort, logging on failure.

    Args:
        p: Path to unlink.

    Returns:
        bool: True if deleted or missing_ok, False if an error occurred.
    """
    try:
        p.unlink(missing_ok=True)
        return True
    except Exception:
        _local_log(f"cleanup: failed to unlink {p}")
        return False


def _ctl_done_ts(ctl: dict, ctl_path: Path) -> float:
    """Determine a control files completion timestamp.

    Args:
        ctl: Parsed control file dict.
        ctl_path: Path to the control file.

    Returns:
        float: Timestamp for sorting and retention decisions.
    """
    return float(ctl.get("done_at") or ctl.get("started_at") or ctl_path.stat().st_mtime)


def cleanup_old_jobs(unit: str, jobs_dir: Path, retention_days: int, keep_last: int = 50) -> int:
    """Remove terminal jobs older than a given retention window.

    Args:
        unit: Unit name for logging.
        jobs_dir: Directory containing job files.
        retention_days: Terminal jobs older than this many days are eligible for deletion.
        keep_last: Always keep the newest `keep_last` terminal jobs.

    Returns:
        int: Count of control files removed.
    """
    cutoff = time.time() - retention_days * 86400
    recs = []

    for ctl_path in jobs_dir.glob("*.ctl.json"):
        ctl = load_ctl(ctl_path) or {}
        pid = int(ctl.get("pid", -1))
        term = ctl.get("terminal_state")
        if pid_alive(pid) or not term:
            continue
        done_ts = _ctl_done_ts(ctl, ctl_path)
        result_file = Path(ctl.get("result_file") or "")
        recs.append({
            "ctl": ctl_path,
            "result": result_file if result_file.is_file() else None,
            "done_ts": done_ts,
        })

    # newest first
    recs.sort(key=lambda r: r["done_ts"], reverse=True)

    removed = 0
    for i, r in enumerate(recs):
        if i < keep_last:
            continue
        if r["done_ts"] >= cutoff:
            continue
        if r["result"]:
            _safe_unlink(r["result"])
        if _safe_unlink(r["ctl"]):
            removed += 1

    if removed:
        juju_log(unit, f"[observer] cleanup removed={removed}")
        _local_log(f"cleanup: removed={removed}")
    return removed


def main() -> int:
    """Entrypoint: parse CLI, ensure singleton, and run the periodic observation loop.

    Returns:
        int: Process return code (0).
    """
    ap = argparse.ArgumentParser(description="Attach to async jobs and update juju status + debug-log.")
    ap.add_argument("--unit", required=True, help="juju unit name, e.g. demo1/0")
    ap.add_argument("--jobs-dir", required=True, help="job control dir, e.g. /var/lib/demo1/jobs")
    ap.add_argument("--interval", type=int, default=10)
    ap.add_argument("--ttl", type=int, default=10, help="seconds to keep terminal message before clearing to idle")
    ap.add_argument("--retention-days", type=int, default=3,
                    help="delete terminal jobs older than N days")
    ap.add_argument("--cleanup-every", type=int, default=43200,  # 12 hours
                    help="seconds between cleanup runs")
    ap.add_argument("--keep-last", type=int, default=50,
                    help="always keep most recent K terminal jobs")
    args = ap.parse_args()

    jobs_dir = Path(args.jobs_dir)
    jobs_dir.mkdir(parents=True, exist_ok=True)

    _ensure_singleton(args.unit)

    _local_log(f"observer starting; juju-exec={JUJU_EXEC!r} unit={args.unit}")
    next_cleanup = 0

    while True:
        try:
            observe_cycle(args.unit, jobs_dir, args.ttl)

            now = time.time()
            if now >= next_cleanup:
                cleanup_old_jobs(args.unit, jobs_dir,
                                 retention_days=args.retention_days,
                                 keep_last=args.keep_last)
                next_cleanup = now + max(60, int(args.cleanup_every))
        except Exception as e:
            _local_log(f"observe_cycle exception: {e!r}")
            try:
                juju_log(args.unit, f"[observer] exception: {e!r}")
            except Exception:
                pass
        time.sleep(max(1, int(args.interval)))


if __name__ == "__main__":
    raise SystemExit(main())
