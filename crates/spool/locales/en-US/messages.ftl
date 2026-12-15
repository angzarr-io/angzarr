# Messages for spool's errors. Each id is an error's code without the
# crate's name, which the build prefixes (coded_diagnostic::build); the
# variables are its args. A nested cause is rendered by its own crate's
# catalog (tidemark's, file-lock's).

## Opening a queue.

unsupported = the delivery guarantee { $guarantee } is not supported by this queue
guarantee-mismatch = the queue { $queue } was created { $stamped }; it cannot be opened { $asked }
meta = the queue's metadata { $path } cannot be read: { $cause }
meta-corrupt = the queue's metadata { $path } is corrupt: { $ext_err_txt }
sequence = the queue's sequence file { $path } holds { $found }, which is no sequence number

## A put refused, nothing written.

key-empty = an entry's key is empty: a receiver could not tell a resend by it
ordering-key-empty = an ordering key is empty: give none for an entry that has none
ordering-key-too-long = an ordering key escapes to { $length } bytes, more than the { $most } an entry's name holds
unencodable = the body cannot be written as JSON: { $ext_err_txt }
pool-lacks-any = the descriptor pool lacks google.protobuf.Any, the form an Any body is written in
unknown-type = the message's type { $type_url } is not in the descriptor pool
undecodable = the message does not decode as { $type_url }: { $ext_err_txt }
unknown-fields = the message { $type_url } holds fields { $message } does not know, which its JSON would lose
unwritable = the message { $type_url } cannot be written as proto3 JSON: { $ext_err_txt }

## Claiming and settling.

not-claimed = { $token } names no entry this consumer holds claimed

## Taking a lock: opening, a put, a claim, a hold.

busy = the lock { $lock } is held by another, so nothing was done: try again
lock = the queue's lock cannot be taken: { $cause }

## The queue's files.

dir = cannot make the queue's directory { $path }: { $ext_err_txt }
list = cannot list the queue's directory { $path }: { $ext_err_txt }
write = cannot write { $path }: { $ext_err_txt }
move = cannot move the entry { $from } to { $to }: { $ext_err_txt }
read = cannot read { $path }: { $ext_err_txt }
remove = cannot remove the spent entry { $path }: { $ext_err_txt }

## A sweep that failed, after what it removed.

sweep = the sweep removed { $tmp } files from tmp/ and { $consumers } liveness locks of consumers gone, then failed: { $cause }

## A stored entry that could not be read, set aside and kept.

bad-name = { $file } is not named as a queued entry
bad-not-one-line = { $file } is not one line ending in a newline
bad-corrupt = { $file } is not a queued entry: { $ext_err_txt }
bad-version = { $file } is of a version this build does not read: { $cause }
bad-unknown-type = { $file } holds a body of type { $type_url }, which the queue's codec does not know
bad-undecodable = { $file } holds a body the queue's codec cannot read: { $ext_err_txt }
