"""Prints what is wrong with how the component of ``<folder>/_log.py`` logs.

    python3 -I log.py <folder>

With the standard library alone: a stand-in takes the place of the client's
``configure_logging``.
"""

import json
import os
import pathlib
import pty
import re
import subprocess
import sys

CLIENT = """
import json, logging, sys
def configure_logging():
    handler = logging.StreamHandler(sys.stdout)
    handler.format = lambda record: json.dumps(vars(record), default=repr)
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
"""
COMPONENT = """
import logging, sys
sys.path.insert(0, sys.argv[1])
{first}
from _log import configure_logging
configure_logging("agg-order")
log = logging.getLogger("shop.order")
log.debug("details")
log.info("paid %s", 3, extra={{"error.type": "late"}})
try:
    1 / 0
except ZeroDivisionError:
    log.exception("failed")
"""


def logged(folder, *, level=None, first=""):
    """What the component writes to a stderr that is a terminal, and to its stdout."""
    told = {} if level is None else {"ANGZARR_LOG": level}
    line = [sys.executable, "-I", "-c", COMPONENT.format(first=first), str(folder)]
    ours, theirs = pty.openpty()
    done = subprocess.run(line, env=told, stdout=subprocess.PIPE, stderr=theirs, text=True)
    os.write(theirs, b"\0")
    os.close(theirs)
    shown = b""
    while not shown.endswith(b"\0"):
        shown += os.read(ours, 65536)
    os.close(ours)
    return shown[:-1].decode().replace("\r\n", "\n"), done.stdout


def wrong(folder):
    (folder / "angzarr.py").write_text(CLIENT)
    shown, out = logged(folder)
    time = r"\d\d:\d\d:\d\d"
    if not re.search(rf"^{time} +INFO agg-order: shop.order: paid 3 error.type=late$", shown, re.M):
        yield f"a terminal does not show the line: {shown}"
    if "\nTraceback (most recent call last):\n  File " not in shown or out:
        yield f"a terminal does not show the traceback: {shown}{out}"
    if "details" in shown or "details" not in logged(folder, level="DEBUG")[0]:
        yield "the level is not the application's"
    if "paid" in logged(folder, level="error")[0] or logged(folder, level="off")[0]:
        yield "the level is not the application's"
    if "paid" not in logged(folder, level="often")[0]:
        yield "a level that is none has nothing logged"
    first = "logging.basicConfig(level=0, format='mine %(message)s')"
    if "mine details\nmine paid 3\n" not in logged(folder, first=first)[0]:
        yield "the author's own way to log is not kept"
    line = [sys.executable, "-I", "-c", COMPONENT.format(first=""), str(folder)]
    done = subprocess.run(line, env={}, capture_output=True, text=True)
    lines = [json.loads(line) for line in done.stdout.splitlines()]
    if [line["angzarr.component.name"] for line in lines] != ["agg-order"] * 2 or done.stderr:
        yield f"without a terminal a line is not JSON that names its component: {done}"


found = list(wrong(pathlib.Path(sys.argv[1])))
print("\n".join(found))
sys.exit(bool(found))
