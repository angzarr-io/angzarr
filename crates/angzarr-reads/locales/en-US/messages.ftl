# Messages for angzarr-reads's errors. Each id is an Invalid code without
# the crate's name, which the build prefixes (coded_diagnostic::build);
# the variables are its args. The crate exports this as
# angzarr_reads::EN_US.

no-aggregate = the stream's aggregate is not named
bad-root = the stream's root is not 16 bytes
unknown-edition = the edition "{ $edition }" is unknown: leave the edition field unset for the main timeline
no-target = the read names no stream: its cover has no root
too-large = the read needs { $books } books and one is allowed: { $pages } pages of at most { $max_pages } pages and { $max_bytes } bytes a book
