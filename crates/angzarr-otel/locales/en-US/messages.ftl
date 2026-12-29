# Messages for angzarr-otel's errors. Each id is an error's code without the crate's
# name, which the build prefixes (coded_diagnostic::build); the variables are its args.
# None says what a variable is set to: it may hold a password.

variable-address = { $variable } is no address that can be sent to: it takes one as http://collector:4317, in which a character of a password that means something in an address is written by its code, as %2F for a slash
variable-encrypted = { $variable } asks for an encrypted connection, which there is over gRPC alone: set OTEL_EXPORTER_OTLP_PROTOCOL to grpc, or send to a collector near by over http
variable-protocol = { $variable } is no protocol that is known here: it takes grpc or http/protobuf
variable-compression = { $variable } asks for what is sent to be compressed: nothing here does, so it is sent as it is
variable-milliseconds = { $variable } is no time: it takes milliseconds, from 1 to 86400000, a day, as 10000
variable-headers = { $variable } is no list of headers: it takes them as authorization=Basic%20abc,tenant=shop, each value in ASCII, and what is no letter or digit in it written by its code
variable-certificate = { $variable } names no file with a certificate that can be read: it takes the path of one in PEM
variable-sampler = { $variable } is no sampler that is known here: it takes always_on, always_off, traceidratio, or one of them after parentbased_
variable-ratio = { $variable } is no ratio: it takes a number from 0 to 1, as 0.1
variable-attributes = { $variable } is no list of attributes: it takes them as deployment.environment.name=test,team=shop
variable-text = { $variable } is no text that can be read: it takes UTF-8
