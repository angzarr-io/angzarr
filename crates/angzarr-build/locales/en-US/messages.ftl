# Messages for this crate's diagnostics. Each id is a diagnostic's code
# without the crate's name, which the build prefixes
# (coded_diagnostic::build); the variables are its args. An id that ends in
# `-fix` is what the user can do about the diagnostic of the id before it: a
# command line looks it up by that name.

no-out-dir = OUT_DIR is unset: run this from a build script
out-dir-not-absolute = the output directory is "{ $path }", not an absolute path (Cargo's OUT_DIR is absolute): a relative one would write the generated files into the working directory
io = { $path }: { $ext_err_txt }
dangling-link = { $path } is a symbolic link to { $target }, where there is nothing: make its target, or remove the link
protoc = protoc failed: { $ext_err_txt }
proto-by-path = { $proto } is the path of a file that others import as { $name }: write that name
proto-absent = { $proto } is in none of the directories where the protos are looked for. protoc failed: { $ext_err_txt }
prost = prost-build failed: { $ext_err_txt }
no-vendored-options = { $root } is named as angzarr's proto root, but does not hold io/angzarr/v1/options.proto: vendor angzarr's protos there, or take them from angzarr-proto's embedded copy (AngzarrProtos::Embedded)
own-root-holds-angzarr-options = { $root } is one of the build's own proto roots but holds io/angzarr/v1/options.proto, which would shadow the copy of angzarr's protos the build declares: remove it from there, or name that root as angzarr's (AngzarrProtos::Vendored)
no-protos = there is no .proto file below { $path }: put the crate's protos there, or name them and their directory in build.rs (angzarr_build::Generation::new().include("..").proto("..").generate())
package-in-two-crates = the types of the package { $package } are in two crates, { $first } and { $second }: give the protos of one another package, or say in build.rs which crate to take them from (angzarr_build::Generation::package)
no-package = { $proto } names no package: write one below its syntax line, such as `package shop.v1;`, by which others name its types
no-domain-type = Where messages like this need no business logic, build.rs generates their Protobuf types alone (angzarr_build::Generation::new().wire_only().generate()); beside an aggregate, that takes a crate of their own
fact-events = The lines to add:{ $lines }
proto-of-nobody = { $proto } is imported, but no crate has its types: add the crate that generates it to [dependencies], and to that crate's Cargo.toml a `links` key, by which Cargo hands its protos on; or name in build.rs the directory it is in (angzarr_build::Generation::include) and, unless it is to be generated here (proto), the crate its types are in (package)
not-declared = build.rs names the component { $name }, but its protos declare none of that name
uv = uv failed: { $ext_err_txt }
not-installed = { $program } is not installed, or not on PATH: a Python project is made with it. Get it at { $url }
protoc-unfit = protoc { $version } does not write message classes that a Python project can use, but the releases from { $first } to { $last } do: install one of these ({ $url }), or name its path in PROTOC
protoc-ahead-of-lock = protoc { $version } writes message classes that protobuf { $locked } refuses, which { $path }/uv.lock has: run `uv lock --upgrade-package protobuf` in { $path }, or use an older protoc
generated-unmarked = { $path } is where a generated file goes, but it does not carry the generated marker (@generated): it was edited by hand, or written in its place, and is not overwritten
generated-unmarked-fix = move your changes out of it (generated files are rewritten on every run; your code goes in the files written once), then restore it or delete it so the next run writes it
