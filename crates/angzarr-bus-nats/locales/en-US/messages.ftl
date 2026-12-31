# Messages for the crate's errors. Each id is an error's code without the
# crate's name, which the build prefixes (coded_diagnostic::build); the
# variables are its args.

stream = JetStream stream { $stream } could not be created or brought to its settings: { $ext_err_txt }
consumer = the consumer of subscription { $subscription } could not be created: { $ext_err_txt }
pull = the messages of subscription { $subscription } could not be pulled, so its live feed is lost: { $ext_err_txt }
settle = a delivery of subscription { $subscription } could not be settled: { $ext_err_txt }
close = the consumer of subscription { $subscription } could not be removed: { $ext_err_txt }
unreached = sequence { $sequence } could not be published to { $subject }, for the server did not answer: { $ext_err_txt }
full = sequence { $sequence } could not be stored for { $subject }, for the stream, the server or the account is at a limit: { $ext_err_txt }
publish = sequence { $sequence } could not be published to { $subject }: { $ext_err_txt }
disconnected = the connection to the server is away: { $ext_err_txt }
