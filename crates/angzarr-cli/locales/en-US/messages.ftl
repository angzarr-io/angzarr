# Messages for this crate's diagnostics. Each id is a diagnostic's code
# without the crate's name, which the build prefixes
# (coded_diagnostic::build); the variables are its args. An id that ends in
# `-fix` is what the user can do about the diagnostic of the id before it.

expose-malformed = --expose { $value } is not <name>=loopback or <name>=ip
expose-malformed-fix = name an aggregate's component and how far it may be reached, e.g. --expose player=loopback
language-malformed = --language { $value } is not <name>=<language>
language-malformed-fix = name the component as its protos do, and its language, e.g. --language player=python
package-malformed = --package { $value } is not <package>=<crate>
package-malformed-fix = name the proto package and the crate that has its types, as Rust names it, e.g. --package shop.v1=::shop
lints = { $config } does not fit its protos ({ $count ->
    [one] 1 problem
   *[other] { $count } problems
 })
options-without-effect = { $path } is kept as it is, so { $options } had no effect
options-without-effect-fix = the file is yours: make the change in it
probe-not-listed = { $config } lists no component "{ $component }"
probe-no-input = component "{ $component }" is of kind { $kind }, which the probe hands an input: name one
probe-no-input-fix = name the message by its type URL: --command for an aggregate, --event for a policy or a projector
payload-unreadable = the payload { $path } could not be read: { $ext_err_txt }
probe-failed = component "{ $component }" failed the probe at its { $step } step
runtime = the program's async runtime did not start: { $ext_err_txt }
working-directory = the working directory could not be read: { $ext_err_txt }
scratch = { $path }, the directory for passing files, took none: { $ext_err_txt }
unwritten = the answer could not be written: { $ext_err_txt }
