"""A reactor, by an author: the act is a file, whose name is the parcel's, so that the
verdict finds what was done before."""

from __future__ import annotations

import os
from pathlib import Path

from ._gen.domain import Deliver, RecordLabel, Skip
from ._gen.logic import ParcelLabel


class DefaultParcelLabel(ParcelLabel):
    def _file(self, ctx):
        return Path(os.environ["LABELS"]) / f"{ctx.source_root}.label"

    def _record(self, ctx):
        return [(ctx.source_root, RecordLabel(label=f"to {ctx.source_root}"))]

    async def parcel_sent_verdict(self, event, ctx):
        return Skip(self._record(ctx)) if self._file(ctx).exists() else Deliver()

    async def parcel_sent(self, event, ctx):
        self._file(ctx).write_text("printed")
        return self._record(ctx)

    def stream_deleted(self, ctx):
        return []

    def stream_ended(self, ctx):
        return []
