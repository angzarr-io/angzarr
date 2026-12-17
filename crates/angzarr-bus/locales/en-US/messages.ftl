# Messages for the crate's errors. Each id is an error's code without the
# crate's name, which the build prefixes (coded_diagnostic::build); the
# variables are its args.

marks-unread = the marks of subscription { $subscription } cannot be read, so it has not started; they are read again until they can be: { $ext_err_txt }
cursor-overflowed = the restart cursor of subscription { $subscription } is older than the store's change feed keeps, so what changed while no serve ran is unknown; it is served live from now, and what it is owed from before is for the diagnostic of behind streams and a triggered catch-up
mark-unmoved = subscription { $subscription } answered sequence { $sequence } of { $stream } handled, and its own mark there is { $mark }, not past it
mark-behind = the mark of subscription { $subscription } on { $stream } is { $mark }, behind { $recorded } where the bus last had it: a mark moved backwards
mark-ahead = the mark of subscription { $subscription } on { $stream } is { $mark }, past the stream's head { $head }: it claims events the stream does not hold
