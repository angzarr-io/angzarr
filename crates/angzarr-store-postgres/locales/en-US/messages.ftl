# Messages for the Postgres adapter's errors, carried in an angzarr-ports
# StoreError as a cause's code and args. A third party's text (the
# server's, the driver's, prost's) is the arg ext_err_txt, verbatim; the
# server's SQLSTATE is sqlstate, where the server answered: a driver
# failure without one is driver-failed. Each id is a code without the
# crate's name, which the build prefixes (coded_diagnostic::build).

unavailable = the database failed (SQLSTATE { $sqlstate }): { $ext_err_txt }
driver-failed = the database driver failed: { $ext_err_txt }
undecodable = a stored value does not decode: { $ext_err_txt }
bad-root = a stored root of { $length } bytes, not a UUID's 16
bad-dead-letter-place = a dead letter's stored place of kind { $kind } and { $length } bytes is neither a sequence nor a command id
bad-replay-outcome = a dead letter's stored replay outcome { $outcome } is no replay outcome
