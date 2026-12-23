# Messages for angzarr-ports' store errors. Each id is a StoreError code
# without the crate's name, which the build prefixes
# (coded_diagnostic::build); the variables are its args. $stream names a
# stream as aggregate/root, with @edition outside the main timeline; $cause is
# the adapter's own error, rendered by its own message, from the adapter's
# catalog. A runtime that forwards these errors under their own codes
# renders them from this catalog, which the crate exports as
# angzarr_ports::EN_US.

store-conflict =
    stream { $stream } holds { $actual ->
        [one] one event
       *[other] { $actual } events
    }, not the { $expected } expected: someone else appended first
store-position-moved = { $handler }'s position on stream { $stream } is { $actual }, not the { $expected } its write expected: another instance moved it
store-reactor-state-moved = { $reactor }'s state on stream { $stream } is at version { $actual }, not the { $expected } its write expected: another instance changed it
store-not-pending = { $owner }'s outbox entry { $id } is not pending: another write cleared it, and recorded what this one claimed it for
store-foreign-row = a write of { $owner }'s holds a { $row } row of { $of }'s: a write holds one component's rows only
store-discontinuous = an append to stream { $stream } gives sequence { $found } where { $expected } was due
store-malformed-stream = { $stream } is no stream: it needs a 16-byte root and, if it names an edition, a non-empty one
store-unavailable = the store is unavailable ({ $class }): { $cause }
store-damaged = the store is damaged, its content not what was written: { $cause }
store-lost = the store's connection is lost for good: the runtime must be restarted: { $cause }
store-migrations-pending = the store has { $pending } migrations pending, which its open does not run: migrate it first
store-backup-uncreatable = the store was not opened: the backup its open must take cannot be created at { $target }: { $cause }
store-unreadable = event { $sequence } of stream { $stream } cannot be read: { $cause }
store-dead-letter-unreadable = a dead letter about stream { $stream } cannot be read: { $cause }
store-unknown-edition = stream { $stream } names an edition that does not exist
edition-name-required = an edition operation needs an edition: main is never forked into or ended
store-edition-not-forked = stream { $stream } is not forked into its edition: only its fork may be written first
store-edition-already-forked = stream { $stream } is already created in its edition, or is on main, which is never forked into
store-edition-ended = stream { $stream } has ended in its edition: an ended stream takes no more events
edition-not-found = edition { $name } does not exist: no stream is forked in it
store-newer-than-build = the store was migrated by a newer build, to level { $applied }; this build knows up to { $build }, so it neither reads nor migrates it
store-migration-failed = migration { $version } failed part way in this store, which is left as it is: repair it, or restore a backup
store-migration-changed = migration { $version } ({ $name }) of this store is not this build's: the store was migrated by a build whose migration { $version } differs, so this build neither reads nor migrates it. Carry it across by exporting it with the build that wrote it, then importing the export into a fresh store with this build
store-migration-missing = migration { $version } was applied to this store, but this build no longer has it
store-migration-unknown = { $version } is not a migration of this build
store-migration-irreversible = migration { $version } has no down, so the store cannot be migrated back past it; nothing was changed
store-wire-newer-than-build = the store was written in wire version { $stamped }; this build reads up to { $build }, so it neither reads nor writes it: run a build at least as new
store-wire-unrecognised = row { $sequence } of stream { $stream } in the { $table } table fits no wire version this build knows, so the store is refused as it is
store-wire-unknown-version = a stored row is marked wire version { $wire }, which this build has no decoder for
store-wire-legacy-transient = the store was written in an older wire version and holds { $outbox } pending outbox entries and { $dead_letters } dead letters, which cannot be carried across: clear them with the build that wrote them, then open it again
store-backup-exists = no backup was written: something is already at { $target }
store-import-target-not-empty = nothing was imported: an import lands only into an empty store, and this one holds rows
store-import-duplicate-row = nothing was imported: it holds a second { $kind } of stream { $stream } { $place }, so the file is not one store's
store-import-snapshot-past-head = nothing was imported: its snapshot of stream { $stream } is at { $sequence }, at or past the stream's head { $head }
store-purge-not-enabled = nothing was purged: purge is not enabled in this build, which keeps all history; build with the `purge` feature to purge
store-suspension-not-found = nothing was resumed: no suspension of aggregate { $aggregate }, stream { $stream }, component { $component } is in place (an empty stream is the whole aggregate, an empty component every handler)
store-import-unkept-row = nothing was imported: it holds a { $kind } row, which this store does not keep, so it would be lost
store-cascade = the store failed, then failed again in its wake; every failure, in order, the first the cause: { $errors }

# A payload's codec (angzarr_ports::CodecError): $type_url is the payload's
# type URL; $ext_err_txt is the decoder's own text; $reason is the domain
# type's own diagnostic, its code and args.
codec-unknown-type = no message type of this application has the type URL { $type_url }
codec-undecodable = a { $type_url } payload's bytes do not decode: { $ext_err_txt }
codec-invalid = a { $type_url } payload decodes, but its type does not hold it: { $reason }
codec-unencodable = a value under { $type_url } is of no type this application's codec encodes
