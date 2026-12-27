# Messages for angzarr-scheduler's errors. Each id is an error's code without
# the crate's name, which the build prefixes (coded_diagnostic::build); the
# variables are its args.

## Its sender's error: nothing is set and nothing is cancelled.

alarm-without-name = the message does not say which alarm it is for: its alarm_id is empty
alarm-without-target = the alarm's target names no stream: it needs an aggregate and a root of 16 bytes

## The clock's report. The alarm stays in the list, and is tried again.

not-fired = the alarm "{ $alarm_id }" of { $aggregate }/{ $root } is due, and the scheduler did not confirm it: { $cause }

## The list of the alarms that are set.

list = the table { $list } of the alarms that are set could not be read or written: { $ext_err_txt }
