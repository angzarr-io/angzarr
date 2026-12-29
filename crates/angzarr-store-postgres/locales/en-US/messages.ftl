# Messages for the Postgres adapter's errors, carried in an angzarr-ports
# StoreError as a cause's code and args. A third party's text (the
# server's, the driver's, prost's) is the arg ext_err_txt, verbatim; the
# server's SQLSTATE is sqlstate, where the server answered: a driver
# failure without one is unanswered, connect-refused or pool-timed-out, or
# else driver-failed. Each id is a code without the
# crate's name, which the build prefixes (coded_diagnostic::build).

unavailable = the database failed (SQLSTATE { $sqlstate }): { $ext_err_txt }
driver-failed = the database driver failed: { $ext_err_txt }
unanswered = the database server did not answer in time: { $ext_err_txt }
connect-refused = no connection to the database server could be made: { $ext_err_txt }
pool-timed-out = every connection of the pool stayed in use: { $ext_err_txt }
undecodable = a stored value does not decode: { $ext_err_txt }
bad-root = a stored root of { $length } bytes, not a UUID's 16
bad-identity = the store's stored identity of { $length } bytes, not a UUID's 16
bad-column = the stored value in the column { $column } is damaged
