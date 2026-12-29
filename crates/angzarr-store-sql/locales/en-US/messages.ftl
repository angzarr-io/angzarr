# Messages for a stored value that is not what a store writes, carried in an
# angzarr-ports StoreError as a cause's code and args. The decoder's text is the arg
# ext_err_txt, verbatim. Each id is a code without the crate's name, which the build
# prefixes (coded_diagnostic::build).

undecodable = a stored value does not decode: { $ext_err_txt }
bad-root = a stored root of { $length } bytes, not a UUID's 16
bad-identity = the store's stored identity of { $length } bytes, not a UUID's 16
bad-column = the stored value in the column { $column } is damaged
