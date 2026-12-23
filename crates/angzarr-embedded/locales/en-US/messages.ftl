# Messages for the angzarr-embedded crate's errors. Each id is an error's
# code without the crate's name, which the build prefixes
# (coded_diagnostic::build); the variables are its args. Messages are
# lowercase fragments, like the English Display, so a nested cause reads
# well inside another message. A condition the spec keys is coded under its
# key, whose English is the spec's catalog (angzarr_proto::REASONS_EN_US;
# decision 14.60), never here.

## The audited kernel, angzarr_embedded's crate root. $stream names a stream as aggregate/root,
## with @edition outside the main timeline.

malformed-no-cover = the book has no cover
malformed-unknown-aggregate = no aggregate "{ $aggregate }" is registered
malformed-no-root = the cover has no root
malformed-bad-root = the root is { $len ->
        [one] one byte
       *[other] { $len } bytes
    }, not a UUID's 16
malformed-empty-edition = the edition is set but empty: the main timeline is the unset edition
malformed-no-page = the book has no page
malformed-no-provenance = the page has no provenance: a command is a client's or produced, a fact external or produced
malformed-no-payload = the command or fact has no payload
malformed-bad-command-id = the command id is { $len ->
        [one] one byte
       *[other] { $len } bytes
    }, not a UUID's 16
malformed-bad-correlation-id = the correlation id is { $len ->
        [one] one byte
       *[other] { $len } bytes
    }, not a UUID's 16
malformed-bad-cause = the produced input's cause cannot name an id: { $reason ->
        [bad-root] its root is not a UUID's 16 bytes
        [missing-cause] it needs a stream with a root, and a sequence
        [empty-edition] its stream's edition is set but empty
        [empty-component] the sending component has no name
       *[other] { $reason }
    }
malformed-produced-without-id = the produced input has no id: its sender's coordinator derives it
malformed-empty-external-id = the fact's external id is empty: it is the fact's identity
malformed-fact-id-not-derived = the fact's id is not the one derived from its external id
malformed-misplaced-expected-sequence = the command names a client as its sender and an expected sequence on its page: a client states its own in its handling

projection-failed = the command committed, then { $failures ->
    [one] projector { $projector } failed: { $error }
   *[other] { $failures } projectors failed, the first { $projector }: { $error }
}
downstream = a policy command down the chain failed, at depth { $depth }: { $error }
sync-deadline-passed = the projector was still running when the call's deadline of { $deadline_ms } ms passed
projector-panicked = the projector { $name } panicked: { $message }
policy-output-no-body = an output holds neither a command nor a fact
fact-output-expects-sequence = a fact output of type { $output_type } expects a sequence, which only a command may
unknown-type = stream { $stream }'s aggregate does not decode the type { $type_url }
invalid-payload = a { $type_url } for stream { $stream } is not a valid value: { $reason }
upcast = upcasting a payload for stream { $stream } failed: { $error }
wrong-aggregate = stream { $stream } was given to the { $expected } aggregate's code
before-snapshot = stream { $stream } holds its events from { $first } on only, after its snapshot
replay-out-of-sequence = page { $index } of the log claims sequence { $found }, not the one due
replay-recorded-backwards = event { $sequence } was recorded before the event before it
replay-incomplete-meta = event { $sequence }'s metadata lacks a well-formed { $field }
replay-wrong-aggregate = a { $found } log was given to the { $expected } aggregate's code

unreadable = event { $sequence } of stream { $stream } cannot be replayed: { $reason }
predecessor-missing = event { $sequence } of stream { $stream } waits on event { $missing }, which no source has

payload-unknown-type = no decoder for the type { $type_url }
payload-decode = a payload of type { $type_url } does not decode
underived-root = the root of an output of type { $input_type } could not be derived from its root field: { $ext_err_txt }
not-snapshotted = a snapshot of { $anchor } was handed to a state that takes none, so it cannot be restored
payload-invalid = a payload of type { $type_url } is not a valid value: { $reason }
wire-missing = { $message }.{ $field } is required and absent
wire-unknown-enum = { $message }.{ $field } holds { $value }, which no variant defines
upcast-unavailable = the upcaster sidecar is not serving ({ $cause }): retry
upcast-rule = the upcast rule from { $source } failed: { $error }
upcast-answer-keys = the upcaster answered other keys than the payloads asked: each page's sequence once, a split whole, or one unsequenced payload for a lone one
upcast-lone-split = the upcast rules split a { $source } into { $parts } parts: nothing splits into none, and a command or a fact cannot split
upcast-answer-type = the upcaster answered a { $from_type } with a { $answered }, which its rules do not produce from it
upcaster-undescribed = aggregate { $aggregate }'s upcaster sidecar is not described yet: it upcasts nothing until it is
handler-stopped = { $handler } is handed nothing of { $stream }: its stream is parked, or it is halted, by its failure setting
writer-wedged = a write to the store { $store } has held its write lock past the wedge bound

## The dead-letter admin (handle::dlq_admin).

dead-letter-not-replayable = dead letter { $id } holding { $payload } is ahead of its handler, which would be handed it again: replay it once its handler has reached it, or delete it

## A projector that keeps its own position (kept.rs; decision 14.172).

positions-unlisted = the projector, which keeps its own position, could not list it: { $code }
handler-not-caught-up = { $component } did not come to the end of { $stream }: { $cause }
stopped-unwritable = the runtime stopped while its store took no writes
unfinished-at-shutdown = { $component } stopped with { $count } streams still owed, { $saved } of them kept for the next start. The first: { $streams }
position-call-missing = the projector is declared to keep its own position but does not implement { $call }
