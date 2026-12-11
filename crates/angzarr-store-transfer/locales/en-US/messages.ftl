# Messages for angzarr-store-transfer's errors. Each id is an error's code
# without the crate's name, which the build prefixes
# (coded_diagnostic::build); the variables are its args. A row is named by
# $kind (page, snapshot, position, dead-letter), $stream
# (aggregate:edition:root, the edition empty for main) and $place (a page's
# sequence, a letter's place, a position's handler).

## Export: refused, nothing written.

store = the store failed: { $cause }
ledger-not-the-builds = the store's migrations ({ $applied }) are not this build's ({ $build }): export it with the build that wrote it
pending-outbox = the outbox holds { $entries } pending entries: let the relay deliver them, then export
undecodable = the { $kind } at { $stream } { $place } does not decode as { $message }
reencoding-differs = the { $kind } at { $stream } { $place } does not re-encode to its stored bytes as { $message }: it holds a field this build does not know
unresolved-type = the { $kind } at { $stream } { $place } holds a payload of type { $type_url }, which no descriptor names
unknown-fields = the { $kind } at { $stream } { $place } holds fields { $message } does not know, at { $path }
unwritable = the { $kind } at { $stream } { $place } could not be written as proto3 JSON ({ $message })
missing-descriptor = the descriptors lack { $message }, which an export writes
descriptor-set = descriptor set { $index } does not decode, or does not join the others
write = the export could not be written ({ $kind })

## Import: a version 1 record left out, with no counterpart in version 2.

left-out-rejected-fact = the dead letter on line { $line } is a refused fact, which schema version 2 does not hold: left out
left-out-reaction-fact = the dead letter on line { $line } is a policy's refused fact, which schema version 2 does not hold: left out
left-out-edition-removal = the dead letter on line { $line } is a failed edition removal, and editions are never removed: left out
left-out-presence-notices = the dead letter on line { $line } holds presence notices, which the spec no longer has: left out
