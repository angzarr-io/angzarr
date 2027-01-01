"""The most usual reactor, by an author: it acts and sends nothing. Each ring is a line of a
file, so that one ring too many is seen."""

from __future__ import annotations

import os
from pathlib import Path

from ._gen.domain import Deliver
from ._gen.logic import ParcelBell


class DefaultParcelBell(ParcelBell):
    def _rung(self):
        return Path(os.environ["LABELS"]) / "bell"

    def parcel_sent_verdict(self, event, ctx):
        return Deliver()  # A bell does not know whether it rang.

    def parcel_sent(self, event, ctx):
        with self._rung().open("a") as rung:
            print("sent", file=rung)

    def stream_deleted(self, ctx):
        pass

    def stream_ended(self, ctx):
        with self._rung().open("a") as rung:
            print("ended", file=rung)
