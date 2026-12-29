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
listen = the command bus could not be listened to on { $subject }: { $ext_err_txt }
too-large = a message of { $size } bytes for { $subject } is larger than the { $limit } that the server takes, and was not sent
answer-too-large = what was sent on { $subject } was answered, and the answer, { $answer_size } bytes, is larger than the { $answer_limit } that the server takes
subject-too-long = the names of a stream make a subject of { $length } bytes on the command bus, which takes { $longest }
bad-subject = { $subject } is no subject of the command bus: { $ext_err_txt }
misaddressed = a message on { $subject } names another stream than its subject
stranger = what answered on { $subject } is no receiver of the command bus: a JetStream stream that covers the subject, or another program
disconnected = the connection to the server is away: { $ext_err_txt }
