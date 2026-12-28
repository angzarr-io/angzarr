# Messages for angzarr-component-serve's errors. Each id is an error's code
# without the crate's name, which the build prefixes (coded_diagnostic::build);
# the variables are its args. What a component's registration or a listener is
# refused for has its own crate's message, never one here.

not-one-component = a program serves one aggregate, policy or projector, with nothing that upcasts for it: registered are { $registered }
no-place = nowhere to serve: "{ $place }" is neither the absolute path of a socket nor an address with a port
signal = the signals that stop the program cannot be heard: { $ext_err_txt }
