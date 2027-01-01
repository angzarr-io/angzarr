#!/bin/sh
# The program that every stand-in of a test is a link to: it does what the file beside the
# link, by the link's name and `.sh`, says. A program that a test wrote itself and ran at
# once could not start ("Text file busy") while another test's new process still held it open
# for writing, as it does for a moment after every fork.
. "$0.sh"
