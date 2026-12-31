# Messages for angzarr-embedded-host's errors. Each id is an error's code
# without the crate's name, which the build prefixes
# (coded_diagnostic::build); the variables are its args. Messages are
# lowercase fragments, like the English Display, so they read well inside
# another message. A condition the spec keys is coded under its key, whose
# English is the spec's catalog (angzarr_proto::REASONS_EN_US; decision
# 14.60), never here.

no-launch = `components.{ $component }.{ $setting }` goes with a `launch`, which the entry does not have: say there what starts the component; one that is part of the program needs neither
upcaster-apart = `components.{ $entry }` launches the upcaster of `{ $component }`: put it under `{ $component }`'s `upcaster:`
launched-too = `components.{ $component }` launches a component that the program has registered itself: take out the `launch`, or do not register it
upcaster-launched-too = `components.{ $component }` launches an upcaster, and the program has registered one of that component itself: take out the `upcaster:`, or do not register it
exposed-by-package = `components.{ $component }.expose` opens nothing: no component of that name is the program's own, and what a package brings, such as the scheduler, nobody reaches from outside
spawn = component "{ $aggregate }": could not start "{ $program }" ({ $kind }: { $ext_err_txt })
exited-early = component "{ $component }" exited before it reported SERVING (status { $status })
probe-stopped = the probe of component "{ $component }" was stopped before its { $step } step ended
describe = component "{ $aggregate }": Describe failed with gRPC code { $grpc_code }: { $cause }
describe-unreached = component "{ $aggregate }": Describe did not reach its child ({ $ext_err_txt })
runtime-gone = the host's executor dropped a task of its start before it ended: its runtime shut down while it started
rerouted = component "{ $component }", a { $component_kind }, is back in a version that follows or sends something else, or, a reactor, says otherwise whether its acts may be repeated: it gets no work until the program that calls it is started anew, which then takes the new version
probe-refused = the probe's command to component "{ $component }" was refused ({ $type_url }): the handle step needs an input the child handles
config-unreadable = the config { $path } could not be read ({ $kind }: { $ext_err_txt })
port = the port that { $setting } names, { $address }, could not be opened: { $ext_err_txt }
store = the store { $store } could not be opened: { $cause }
# $variables gave settings that $cause may be about, which has a variable's name for what
# it held.
by-variable = this may be due to what the environment sets ({ $variables }): { $cause }
wedged-write-factor-too-small = { $key_path } is { $factor }: the wedge bound is at least { $least } lock waits
put-back-after-zero = dead letters cannot be put back after no time at all: the age to put one back at is above zero
not-caught-up = not everything was caught up: { $left }
