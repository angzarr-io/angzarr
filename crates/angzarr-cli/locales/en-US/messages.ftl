# Messages for this crate's diagnostics. Each id is a diagnostic's code
# without the crate's name, which the build prefixes
# (coded_diagnostic::build); the variables are its args. An id that ends in
# `-fix` is what the user can do about the diagnostic of the id before it.

expose-malformed = --expose { $value } is not <name>=loopback or <name>=ip
expose-malformed-fix = name an aggregate's component and how far it may be reached, e.g. --expose player=loopback
language-unsaid = say --lang python or --lang rust, and with rust --lang <name>=python for each component in Python
language-unknown = --lang { $value } names no language that code is written in; say --lang python or --lang rust, and with rust --lang <name>=python for each component in Python
language-twice = the project has one language: say --lang rust or --lang python once, and with rust --lang <name>=python for a component in Python
language-of-part-twice = component "{ $name }" is given a language twice; say one
language-mixed = component "{ $name }" is given a language of its own, which none has in an application in Python: for a component in Rust the application is in Rust, --lang rust, with --lang <name>=python for each in Python
components-not-in-python = `scaffold components` writes Rust; in an application in Python, `scaffold app --lang python` writes the components that are new
option-of-other = { $option } says nothing of an application in { $language }: leave it out
protos-unsaid = say the .proto files of the application, and with -I the directory that they are in. A ready application to copy is in { $examples }
app-named-in-rust = { $name } is no .proto file, and an application in Rust takes no name: say its folder with --dir { $name }, and each .proto file with its ending
app-named-twice = { $first } and { $second } both read as the application's name: say one, and each .proto file with its ending
app-without-protos = { $path } has no .proto file: put those of the application there, or say with -I the directory that they are in. A ready application to copy is in { $examples }
language-of-part = component "{ $name }" is given a language of its own, which only `scaffold app` takes: a component in Python has a project, which `scaffold python` writes
package-malformed = --package { $value } is not <package>=<crate>
package-malformed-fix = name the proto package and the crate that has its types, as Rust names it, e.g. --package shop.v1=::shop
lints = { $config } does not fit its protos ({ $count ->
    [one] 1 problem
   *[other] { $count } problems
 })
options-without-effect = { $path } is kept as it is, so { $options } had no effect
options-without-effect-fix = the file is yours: make the change in it
kept-lacks = { $path } is kept as it is, and { $main } does not compile until it has:{ $lines }
kept-lacks-fix = add these lines: in Cargo.toml each below its table's heading, in lib.rs at the top level
profiles-left-out = { $path } has no build profiles, as Cargo reads those of a workspace at its root alone; for the fast dev and test builds of an application by itself, put into the workspace's Cargo.toml: [profile.dev] with debug = 0 and strip = true, and [profile.dev.package."*"] with opt-level = 2
probe-not-listed = { $config } launches no component "{ $component }"
probe-no-input = component "{ $component }" is handed an input by the probe: name one
probe-no-input-fix = name the message by its type URL: --command for an aggregate, --event for a policy, a projector or a reactor
payload-unreadable = the payload { $path } could not be read: { $ext_err_txt }
probe-failed = component "{ $component }" failed the probe at its { $step } step
runtime = the program's async runtime did not start: { $ext_err_txt }
working-directory = the working directory could not be read: { $ext_err_txt }
scratch = { $path }, the directory for passing files, took none: { $ext_err_txt }
unwritten = the answer could not be written: { $ext_err_txt }
