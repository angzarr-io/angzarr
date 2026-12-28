# Messages for the crate's errors. Each id is an error's code without the
# crate's name, which the build prefixes (coded_diagnostic::build); the
# variables are its args.

topology = the exchange or queue { $name } could not be made: { $ext_err_txt }
no-delay = the server would bring what is given back again at once: angzarr needs RabbitMQ 4.3 or later
bad-name = RabbitMQ takes no name like { $name }: one has at most 255 bytes, and no zero among them
consume = the queue { $queue } could not be read: { $ext_err_txt }
lost = the connection that brings the messages of { $queue } is lost: { $ext_err_txt }
publish = sequence { $sequence } of a stream of { $aggregate } could not be published: { $ext_err_txt }
refused = the server refused sequence { $sequence } of a stream of { $aggregate }: a queue that it goes to is full
unanswered = the server did not confirm sequence { $sequence } of a stream of { $aggregate } in time
too-large = sequence { $sequence } of a stream of { $aggregate } makes a message of { $size } bytes, more than the { $limit } that the server takes, and was not sent
