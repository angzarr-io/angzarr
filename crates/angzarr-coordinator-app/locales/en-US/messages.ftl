# Messages for angzarr-coordinator-app's errors, those of the program
# `angzarr-coordinator` and of each that has its components inside. Each id is an error's code without the crate's name, which
# the build prefixes (coded_diagnostic::build); the variables are its args. An error
# that a library refused the program with has that library's message, never one here.

setting-place = { $variable } is "{ $value }": it takes the absolute path of the socket that the business process serves, as /run/angzarr/component.sock, or its host and port, as 127.0.0.1:50050
setting-socket = { $variable } is "{ $value }": an ingester's coordinator needs it, and it takes the absolute path of a socket that the coordinator makes and the ingester's program is told too, as /run/angzarr/coordinator/coordinator.sock
setting-postgres = { $variable } is missing, or no address of a Postgres database: it takes one, as postgres://user:password@host:5432/database, in which a character of a password that means something in an address is written by its code, as %2F for a slash
setting-postgres-parameter = { $variable } has a parameter that is not known: after its question mark it takes statement-cache-capacity, host, hostaddr, port, dbname, user, password, application_name and options
setting-postgres-plain = { $variable } asks for an encrypted connection, by sslmode or a certificate, and this program cannot encrypt what it sends to Postgres: take that out of the address, and let the database be reached over a closed network only
setting-broker = { $variable } is missing, or no address of a broker: it takes that of NATS, as nats://user:password@host:4222 or without the login, or of RabbitMQ, as amqp://user:password@host:5672, in which a character of a password that means something in an address is written by its code, as %2F for a slash
setting-pattern = { $variable } is "{ $value }": it takes an http address that holds { $placeholder } where an aggregate's name goes, as { $example }
setting-address = { $variable } is "{ $value }": it takes the http address of that aggregate's coordinator, as http://agg-order:50051
setting-listener = { $variable } is "{ $value }": it takes an IP address of this machine and a port, as 0.0.0.0:50051, and no host name
setting-time = { $variable } is "{ $value }": it takes a time of more than nothing, as 20s or 2m
setting-instant = { $variable } is "{ $value }": it takes a date and a time with its zone, as 2027-01-01T00:00:00Z
setting-count = { $variable } is "{ $value }": it takes a number, 1 or more
setting-count-or-none = { $variable } is "{ $value }": it takes a number, 0 or more
setting-schema = { $variable } is "{ $value }": it takes the name of a schema, of letters, digits, "-" and "_", 63 at most, which does not begin with pg_
setting-one-schema = { $variable }, which is "{ $value }", and ANGZARR_STORE_URL, by its options, search_path, both name a schema: take one of the two away
setting-log-level = { $variable } is "{ $value }": it takes error, warn, info, debug or trace
setting-name = { $variable } is "{ $value }": it takes letters, digits, "-" and "_"
usage = the program does not know "{ $argument }": without a word it runs the coordinator, and it takes `migrate`, which updates the database once and ends, and `drain`, which has the running coordinator hand off its work
operators-call = this port, that of commands and facts, takes no { $call } but the DeleteStream of a handler, which names the handler and the event that led to it: ask the coordinator's management port, 50052 unless ANGZARR_MANAGEMENT_LISTEN says otherwise
migrations-pending = the database lacks { $pending } of this program's migrations, and it is updated only on request: run `{ $program } migrate` with the same ANGZARR_STORE_URL, and ANGZARR_STORE_SCHEMA if that is set, once, then start this again
handle-from-projector = ANGZARR_HANDLE_FROM is set for "{ $component }", a projector, which takes no start time: it shows the whole history, and would lack all that is older. Take the setting away
handle-from-aggregate = ANGZARR_HANDLE_FROM is set for "{ $component }", an aggregate, which takes no start time: it handles no other component's events. Take the setting away
handle-from-ingester = ANGZARR_HANDLE_FROM is set for "{ $component }", an ingester, which takes no start time: it handles no events, and where a feed begins is its program's to say. Take the setting away
streams-at-once-no-handler = ANGZARR_STREAMS_AT_ONCE is set for "{ $component }", which handles no events: only a policy, a projector or a reactor does. Take the setting away
dead-letter-after-crashes-aggregate = ANGZARR_DEAD_LETTER_AFTER_CRASHES is set for the aggregate "{ $component }", which handles no events and so has no dead letters. Take the setting away
bus-not-connected = the event bus has not been reached since the start: it is tried on, and nothing that is recorded is lost
nothing-inside = this program has no component in it, so there is nothing to run: whoever builds it has to register one
migration-stopped = the update of the database was told to stop before it was done: what was not finished is taken back, and `{ $program } migrate` goes on from there
migration-denied = the database "{ $database }" does not let the login "{ $login }" make this program's tables: { $ext_err_txt }. Either let it make the schema that ANGZARR_STORE_SCHEMA names, by GRANT CREATE ON DATABASE "{ $database }" TO "{ $login }"; or make for it the schema that is named there, or in the address, by CREATE SCHEMA "..." AUTHORIZATION "{ $login }". If the schema is there and another login made it, use that login: a grant does not help. Then run this again
not-told = the coordinator, process { $process }, cannot be told to drain: { $ext_err_txt }
bus-refused = the address in ANGZARR_EVENT_BUS_URL cannot be used: { $ext_err_txt }
system-refused = the operating system refused the program what it needs: { $ext_err_txt }
