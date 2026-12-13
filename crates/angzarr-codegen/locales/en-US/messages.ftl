# Messages for this crate's diagnostics. Each id is a diagnostic's code
# without the crate's name, which the build prefixes
# (coded_diagnostic::build); the variables are its args. A condition the
# spec keys is coded under its key, whose English is the spec's catalog
# (angzarr_proto::REASONS_EN_US; decision 14.157), never here.

descriptors = the descriptor set does not decode: { $ext_err_txt }
file-not-in-set = { $file } is not in the descriptor set
no-wire-path = no Rust path is given for the prost types of package { $package }
unparsable-path = the Rust path { $path } given for package { $package } does not parse as a Rust path
no-domain-path = { $message } holds types of package { $package }, but no Rust path is given for its domain layer
scaffold-impl-not-found = { $path } holds no decorated impl of { $component }; it is left as it is
scaffold-no-component = the scaffold's configuration takes snapshots of { $component }, which the protos declare as a policy or a projector: it holds no state
python-no-aggregate = the protos declare no component of the aggregate, or named, { $aggregate }
app-manifest = the manifest does not read as one: { $ext_err_txt }
app-domain-path = the domain crate's { $path } is no Rust path: name it as Rust does (examples_proto, not examples-proto)
app-unknown-language = { $name } is in { $language }, which has no default launch; give it a launch
app-empty-launch = { $name }'s launch names no program
unapplied-emit = { $command } emits { $event }, which no (event) entry for its component names: nothing folds it
unowned-target = { $policy } sends to the aggregate { $aggregate }, which no aggregate or process manager of the protos owns
unproduced-source = { $policy } reacts to the aggregate { $aggregate }, which no aggregate or process manager of the protos produces
idle-component = { $component } is named by no (command), (fact) or (event) entry: it handles nothing
no-starting-input = { $component } is a process manager listing no starting_types: it can never start an instance
never-refused = { $command } refuses nothing: it is never refused, so should this be a fact?
cycle = the sends and subscriptions form the cycle { $cycle }; a game loop is a legitimate cycle, but check it is meant
consumer-skipped = the consumer { $consumer } of { $event } is outside this generation and was skipped; cross-aggregate references generally should not exist, so check it
policy-skipped = the policy { $policy } needs the aggregate { $aggregate }, which no component of this generation owns, and was skipped; generate its protos together, or check the reference
process-manager-skipped = the process manager { $process_manager } handles events of the aggregate { $aggregate }, which no component of this generation owns, and was skipped; generate its protos together, or check the reference
