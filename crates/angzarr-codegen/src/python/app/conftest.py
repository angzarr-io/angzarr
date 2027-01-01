"""Starts the application for the tests, once for all of them, its events in memory.

Written once by ``angzarr scaffold app`` and yours from then on.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import grpc
import pytest

PROJECT = Path(__file__).parent.parent


@dataclass(frozen=True, kw_only=True)
class Application:
    """The running application."""

    address: str  # Where it takes calls.
    folder: Path  # Where its log is, and what its components write.
    process: subprocess.Popen[bytes]

    def runs(self) -> bool:
        return self.process.poll() is None

    def log(self) -> str:
        return (self.folder / "log").read_text(errors="replace")


@pytest.fixture(scope="session")
def application(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Application]:
    program = shutil.which("angzarr-app")
    if program is None:
        pytest.fail("angzarr-app is not on the PATH: README.md says how to get it")
    folder = tmp_path_factory.mktemp("application")
    address = f"127.0.0.1:{_free_port()}"
    env = {
        **os.environ,
        "ANGZARR_LISTEN": address,
        "ANGZARR_STORE_IN_MEMORY": "true",
        "{PACKAGE}_DATA": str(folder),
    }
    with (folder / "log").open("wb") as log:
        process = subprocess.Popen([program], cwd=PROJECT, env=env, stderr=log)
    started = Application(address=address, folder=folder, process=process)
    try:
        _wait_until_it_answers(started)
        yield started
    finally:
        process.terminate()
        process.wait(timeout=30)


def _free_port() -> int:
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        return free.getsockname()[1]


def _wait_until_it_answers(application: Application) -> None:
    """Until every component is ready: it answers nobody before."""
    until = time.monotonic() + 60
    while time.monotonic() < until and application.runs():
        with grpc.insecure_channel(application.address) as channel:
            try:
                grpc.channel_ready_future(channel).result(timeout=0.5)
                return
            except grpc.FutureTimeoutError:
                continue
    pytest.fail(f"the application did not start:\n{application.log()}")
