"""Process helpers for the capture daemon and its encoder checks: start a process
as the capture user in its own process group, stop one, and the environment they
run with. Imported by the daemon (python -m app.capture.daemon) and encoder.py.
"""
from __future__ import annotations

import os
import signal
import subprocess

RUN_DIR = '/tmp/fc-capture-run'
PULSE_SOCKET = os.path.join(RUN_DIR, 'pulse.sock')


def _spawn(cmd: list[str], *, uid: int, gid: int, env: dict, nice: int = 0,
           stdout=subprocess.DEVNULL, log_name: str = '', groups=(), stdin=None,
           pass_fds=()) -> subprocess.Popen:
    def _preexec():
        os.setsid()
        if nice:
            os.nice(nice)
    stderr = subprocess.DEVNULL
    if log_name:
        stderr = open(os.path.join(RUN_DIR, f'{log_name}.log'), 'ab')
    proc = subprocess.Popen(cmd, env=env, user=uid, group=gid, extra_groups=list(groups),
                            stdin=stdin, stdout=stdout, stderr=stderr, preexec_fn=_preexec,
                            close_fds=True, pass_fds=tuple(pass_fds))
    if log_name:
        stderr.close()
    return proc


def _kill(proc: subprocess.Popen | None, grace: float = 3.0) -> None:
    if proc is None or proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except OSError:
        pass
    try:
        proc.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            pass
        try:
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            pass


def _base_env(uid_home: str) -> dict:
    return {
        'PATH': '/usr/local/bin:/usr/bin:/bin',
        'HOME': uid_home,
        'XDG_RUNTIME_DIR': RUN_DIR,
        'XDG_CONFIG_HOME': os.path.join(uid_home, '.config'),
        'PULSE_SERVER': f'unix:{PULSE_SOCKET}',
        'LANG': 'C.UTF-8',
    }
