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
undecodable = the { $kind } at { $stream } { $place } does not decode as { $message }: { $ext_err_txt }
reencoding-differs = the { $kind } at { $stream } { $place } does not re-encode to its stored bytes as { $message }: it holds a field this build does not know
unresolved-type = the { $kind } at { $stream } { $place } holds a payload of type { $type_url }, which no descriptor names
unknown-fields = the { $kind } at { $stream } { $place } holds fields { $message } does not know, at { $path }
unwritable = the { $kind } at { $stream } { $place } could not be written as proto3 JSON ({ $message }): { $ext_err_txt }
missing-descriptor = the descriptors lack { $message }, which an export writes
descriptor-set = descriptor set { $index } does not decode, or does not join the others: { $ext_err_txt }
write = the export could not be written ({ $kind }): { $ext_err_txt }

## Import, check and upgrade: refused, nothing landed or written.

import-read = the file could not be read ({ $kind }): { $ext_err_txt }
import-not-an-export = line { $line } is no header of an angzarr store export
import-version = the file's version is not one this build reads (line { $line }): { $cause }
import-unparsable = line { $line } is no record of the file's version: { $ext_err_txt }
import-unresolved-type = line { $line } holds a payload of type { $type_url }, which no descriptor names
import-undecodable = line { $line } does not decode as { $message }: { $ext_err_txt }
import-truncated = the file is not whole: its end counts { $expected } records, and { $found } were read
import-counts-differ = the records of stream { $stream } are not what the file's end counts of it
import-ledger-not-the-builds = the target's migrations ({ $applied }) are not this build's ({ $build }): import into a store this build made
import-store = the import was refused: { $cause }
import-missing-descriptor = the descriptors lack { $message }, which an import reads
import-rewrite = the upgraded file could not be written: { $cause }

## Import: a version 1 record left out, with no counterpart in version 2.

left-out-rejected-fact = the dead letter on line { $line } is a refused fact, which schema version 2 does not hold: left out
left-out-reaction-fact = the dead letter on line { $line } is a policy's refused fact, which schema version 2 does not hold: left out
left-out-edition-removal = the dead letter on line { $line } is a failed edition removal, and editions are never removed: left out
left-out-presence-notices = the dead letter on line { $line } holds presence notices, which the spec no longer has: left out
