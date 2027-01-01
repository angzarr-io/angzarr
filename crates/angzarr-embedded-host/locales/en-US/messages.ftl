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
spawn = component "{ $aggregate }": could not start "{ $program }" ({ $kind }: { $ext_err_txt }): is it installed, and on the PATH? One that `launch` gives by a path has to be there, and to be a program
no-dir = component "{ $component }": its `dir`, { $dir }, is not a folder that is there, so nothing was started in it
exited-early = component "{ $component }" ended (status { $status }) before it was ready: what it printed stands above
never-ready = component "{ $component }" runs, but did not say in time that it is ready (its health: { $status }). What it printed stands above, if anything. It has to answer on the socket that it finds in ANGZARR_SOCKET, as a program made by `angzarr scaffold` does; one that needs longer to start gets it by `supervision.handshake_timeout_ms`
probe-stopped = the probe of component "{ $component }" was stopped before its { $step } step ended
describe = component "{ $aggregate }": Describe failed with gRPC code { $grpc_code }: { $cause }
describe-unreached = component "{ $aggregate }": Describe did not reach its child ({ $ext_err_txt })
runtime-gone = the host's executor dropped a task of its start before it ended: its runtime shut down while it started
rerouted = component "{ $component }", a { $component_kind }, is back in a version that follows or sends something else, or, a reactor, says otherwise whether its acts may be repeated: it gets no work until the program that calls it is started anew, which then takes the new version
probe-refused = the probe's command to component "{ $component }" was refused ({ $type_url }): the handle step needs an input the child handles
config-unreadable = the config { $path } could not be read ({ $kind }: { $ext_err_txt })
port = the port that { $setting } names, { $address }, could not be opened: { $ext_err_txt }
store = the store { $store } could not be opened: { $cause }
no-scheduler = "{ $component }" sets alarms, and nothing would let them go off. For the program angzarr-app, list the scheduler under `components:` too, as `{ $entry }`; in a `main` of your own, start it by `.with_package(angzarr_scheduler::package)`
# $variables gave settings that $cause may be about, which has a variable's name for what
# it held.
by-variable = this may be due to what the environment sets ({ $variables }): { $cause }
wedged-write-factor-too-small = { $key_path } is { $factor }: the wedge bound is at least { $least } lock waits
put-back-after-zero = dead letters cannot be put back after no time at all: the age to put one back at is above zero
not-caught-up = not everything was caught up: { $left }
