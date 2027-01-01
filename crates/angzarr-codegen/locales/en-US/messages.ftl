# Messages for this crate's diagnostics. Each id is a diagnostic's code
# without the crate's name, which the build prefixes
# (coded_diagnostic::build); the variables are its args. A condition the
# spec keys is coded under its key, whose English is the spec's catalog
# (angzarr_proto::REASONS_EN_US; decision 14.157), never here.

descriptors = the descriptor set does not decode: { $ext_err_txt }
file-not-in-set = { $file } is not in the descriptor set
member-taken = { $declared } would generate the name { $name } in { $item }, which has that name itself: rename it
no-letter = { $declared }, in { $file }, has a name without a letter, an enum's value beside the name of its enum, and no Rust name can be made of it: rename it
component-lower-case = { $component }, in { $file }, begins with a lower-case letter, as the variables of the generated Rust do: begin it with a capital
not-rust = the code generated from your protos is no Rust: { $ext_err_txt }. This is a fault of angzarr, not of your protos: please report it with them
no-wire-path = no Rust path is given for the prost types of package { $package }
unparsable-path = the Rust path { $path } given for package { $package } does not parse as a Rust path
no-domain-path = { $message } holds types of package { $package }, but nothing says which crate has them: name it in build.rs (angzarr_build::Generation::package) or to `angzarr scaffold components` (--package { $package }=::the_crate)
scaffold-impl-not-found = { $path } holds no decorated impl of { $component }; it is left as it is
python-no-aggregate = the protos declare no component of the aggregate, or named, { $aggregate }
python-ingester = { $component } is an ingester, which no Python project serves: declare it in protos of an application in Rust
python-unlisted = angzarr.yaml does not list every component of the protos. Add below its `components:`, two spaces in, and run this again:{ $lines }
python-no-component = the protos declare no component, so there is nothing to serve
python-name-taken = { $first } and { $second } would both be { $name } in Python: rename one of them in the protos. Two types of two packages can stay as they are in a component written in Rust
python-name-unusable = { $declared } cannot be { $name } in Python: that is no name there, opens with an underscore, or is one that protobuf itself uses; rename it in the protos
python-type-unwritten = the field { $field } of { $message } is a { $type_name }, which the generated Python has no form for: give the field another type, or write the component in Rust
python-unsendable = { $component } sends { $sends }, which the Python client cannot carry: it has no output that names the aggregate; write the component in Rust
app-manifest = the manifest does not read as one: { $ext_err_txt }
app-no-such-component = no component is called { $name }; there are: { $known }
app-domain-path = the domain crate's { $path } is no Rust path: name it as Rust does (examples_proto, not examples-proto)
app-empty-launch = { $name }'s launch names no program
app-no-launch = `components.{ $name }.{ $setting }` goes with a `launch`, which the entry does not have: say there what starts the component; one that is part of the program needs neither
app-upcaster-apart = `components.{ $name }` launches the upcaster of `{ $component }`: put it under `{ $component }`'s `upcaster:`
app-ingester-launched = `components.{ $name }` launches an ingester, of which angzarr calls nothing: take the entry out, and run that program yourself
app-exposed-by-package = `components.{ $name }.expose` opens nothing: the scheduler comes with its package, and nobody reaches it from outside
facts-of-one-name = { $message } takes { $first } and { $second }, two facts of one name: it says by the name alone which events it records for a fact, so it can take one of them; leave the other to another aggregate, or rename it
aggregate-name = the aggregate of { $component } is "{ $aggregate }"; name it with ASCII letters, digits, - and _, starting with a letter
aggregate-twice = { $first } and { $second } are both the aggregate "{ $aggregate }", so each would read the other's events as its own: give one of them another name
id-part-on-non-fact = the field { $field } of { $message } is marked (id_part), but { $message } is no fact
id-part-field-type = the field { $field } of { $message } is marked (id_part), but it is a list or a map, an Any, or a message that holds one, which no id can be made from
event-elsewhere = { $handler } follows { $event }, whose aggregate is generated elsewhere
undeclared-component = no proto declares { $component }, which the file lists: that is right for one that is written by hand or that a package brings; check the name
no-scheduler = { $component } sets alarms, which go off by the scheduler alone, and the file does not list it: add `{ $entry }` below its `components:`. A program of yours in Rust also needs `.with_package(angzarr_scheduler::package)` in its main, and does not start without that once it is listed
idle-component = { $component } takes nothing
never-refused = { $command } refuses nothing: it is never refused, so should this be a fact?
cycle = the sends and subscriptions form the cycle { $cycle }; a cycle that ends by itself is fine, so check that this one is meant to be there
policy-skipped = the policy or reactor { $policy } needs the aggregate { $aggregate }, which no component of this generation owns, and was left out; generate their protos together, or generate it in a crate of its own, of policies and reactors alone
