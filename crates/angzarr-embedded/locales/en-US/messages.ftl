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
malformed-unknown-edition = the edition "{ $edition }" is unknown: leave the edition field unset for the main timeline
malformed-no-page = the book has no page
malformed-no-provenance = the page has no provenance: a command is a client's or produced, a fact external or produced
malformed-no-payload = the command or fact has no payload
malformed-no-command-id = the command has no id: its sender gives it one, and the same one each time it sends it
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
malformed-empty-external-id = the fact has no id: its external id is empty, and of the fields that its type marks as the parts of one it holds none, or one more than once
malformed-fact-id-not-derived = the fact's id is not the one derived from its external id or, without one, from the fields that its type marks as the parts of its id

compensation-no-fact-of = a refusal is compensated with { $payload_type }, which is no fact of { $aggregate }, the aggregate whose event caused the refused command
output-of-another-event = an output names { $named } as its cause, not the event it was answered to, { $handed }
name-with-nul = the component { $component } has a NUL character in its name, or in the name of an aggregate it names, which not every store can hold
handles-no-events = a number of streams at once is set for "{ $component }", which handles no events here: only a policy, a projector or a reactor does. Take its streams_at_once out, or name the one that is meant
no-start-time = a start time is set for "{ $component }", which is no policy and no reactor here: only these two take one. Take its handle_from out, or name the one that is meant
zero-limit = the limit { $limit } is zero, which would let nothing through: give it more, or leave it out
policy-output-no-body = an output holds neither a command nor a fact
malformed-delete = the delete is malformed in its { $field }
malformed-end = the request to end a stream is malformed in its { $field }
deletes-elsewhere-not-given = another process has the aggregate { $aggregate }, and the application did not say what deletes its streams there
delete-waits-unwritten = a delete that names handlers to wait for is not built: name none
unknown-type = stream { $stream }'s aggregate does not decode the type { $type_url }
invalid-payload = a { $type_url } for stream { $stream } is not a valid value: { $reason }
upcast = upcasting { $sequence ->
        [none] a payload for
       *[other] event { $sequence } of
    } stream { $stream } failed: { $error }
wrong-aggregate = stream { $stream } was given to the { $expected } aggregate's code
before-snapshot = stream { $stream } holds its events from { $first } on only, after its snapshot
replay-out-of-sequence = page { $index } of the log claims sequence { $found }, not the one due
replay-recorded-backwards = event { $sequence } was recorded before the event before it
replay-incomplete-meta = event { $sequence }'s metadata lacks a well-formed { $field }
replay-wrong-aggregate = a { $found } log was given to the { $expected } aggregate's code

unreadable = event { $sequence } of stream { $stream } cannot be replayed: { $reason }
events-not-sent-back = the call on stream { $stream } was accepted, and its answer came without the events, too large for what carried it: what was recorded stands, so read it from the stream

payload-unknown-type = no decoder for the type { $type_url }
payload-decode = a payload of type { $type_url } does not decode
feed-position-unreadable = the place kept for the feed { $feed } is none that the ingester can read: it counts its places by another type than before
ingest-outcomes-untold = of { $facts } facts handed in, the ingester's coordinator said of { $outcomes } whether it took them in: ask for the feed again, or send again under the same id
underived-root = the root of an output of type { $input_type } could not be derived from its root field: { $ext_err_txt }
not-snapshotted = a snapshot of { $anchor } was handed to a state that takes none, so it cannot be restored
payload-invalid = a payload of type { $type_url } is not a valid value: { $reason }
wire-missing = { $message }.{ $field } is required and absent
wire-unknown-enum = { $message }.{ $field } holds { $value }, which no variant defines
wire-not-a-time = { $message }.{ $field } holds a time that is none, or an instant past the last that can be held, 9999-12-30T22:00Z
upcast-unavailable = the upcaster sidecar is not serving ({ $cause }): retry
upcast-rule = the upcast rule from { $source } failed: { $error }
answer-unwritten = the command's handler is not written yet: { $at } has the line to replace
upcast-answer-keys = the upcaster answered other keys than the payloads asked: each page's sequence once, or one unsequenced payload for a lone one
upcast-answer-type = the upcaster answered a { $from_type } with a { $answered }, which its rules do not produce from it
upcaster-undescribed = the upcaster of "{ $name }" is not described yet: it upcasts nothing until it is
handler-stopped = { $handler } is handed nothing of { $stream }: it is stopped there
writer-wedged = a write to the store { $store } has held its write lock past the wedge bound

stopped-unwritable = the runtime stopped while its store took no writes
another-copy-at-work = another copy of the handler is at work on the stream, or may still be: ask again later
measures-overdue = the store did not say in time what waits for the handlers
others-given-alone = other events of the handler, which were open together when their program ended, are given one by one first
unnamed = a component was given an empty name: its positions and its dead letters are kept under its name
