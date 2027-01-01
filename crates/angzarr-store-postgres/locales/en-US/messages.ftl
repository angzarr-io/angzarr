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
statements-mixed = a connection pooler between this program and Postgres mixes up the prepared statements of its clients, so that one's could run with another's values. In PgBouncer, 1.21 or newer, set max_prepared_statements above 0, as it is by itself from 1.24 on; or have it lend by session (pool_mode = session); or connect to Postgres itself
