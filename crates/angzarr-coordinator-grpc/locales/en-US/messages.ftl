# Messages for angzarr-coordinator-grpc's errors. Each id is an error's code
# without the crate's name, which the build prefixes
# (coded_diagnostic::build); the variables are its args.
# The crate exports this as angzarr_coordinator_grpc::EN_US. A condition
# the spec keys is coded under its key, whose English is the spec's catalog
# (angzarr_proto::REASONS_EN_US; decision 14.157), never here.

authorization-repeated = the request carries more than one authorization header
authorization-not-text = the authorization header is not text
authorization-not-bearer = the authorization header is not a bearer credential
authorization-empty = the bearer credential is empty
temporal-query-no-point = the query is as of a point in time and names no point: neither a time nor a sequence
temporal-query-not-a-time = the query is as of a time that is none, or past the last that can be held, 9999-12-30T22:00Z: its { $field }
listen-socket-in-use = another process is listening on { $path }
listen-not-a-socket = { $path } exists and is not a socket
listen-directory-not-private = the directory of the socket, { $path }, is not a directory we own with mode 0700
listen-zero-limit = the server's { $limit } is zero, which would end what it is for as soon as it begins, or repeat it without a pause: give it a time
listen-io = { $op } of { $target } failed: { $error }
