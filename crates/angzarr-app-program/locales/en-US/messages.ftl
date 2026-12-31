# Messages for the errors of the program angzarr-app. Each id is an error's code without the
# crate's name, which the build prefixes (coded_diagnostic::build); the variables are its
# args. An error of angzarr's libraries has its library's message, never one here.

usage = "{ $argument }" is not known: it is called as angzarr-app [FILE], where FILE is angzarr.yaml in this folder unless it is said, or with --help
no-file = there is no { $path }: start angzarr-app in the folder of your angzarr.yaml, or name the file, as angzarr-app shop/angzarr.yaml
no-components = { $path } lists no component, and this program has none of its own: list each under `components:` by its name, with the `launch` that starts it, as `agg-game:` and under it `launch: [uv, run, --locked, python, -m, tictactoe, agg-game]`
no-launch = `components.{ $component }` has no `launch`, and nothing of that name is inside this program: say there what starts it, as `launch: [uv, run, --locked, python, -m, tictactoe, agg-game]`. Only the scheduler of alarms, `{ $entry }`, needs none
no-scheduler = "{ $component }" sets alarms, and nothing would let them go off: list the scheduler under `components:` too, as `{ $entry }`
log-level = ANGZARR_LOG is "{ $value }": it takes error, warn, info, debug or trace
system-refused = the system refused the program: { $ext_err_txt }
