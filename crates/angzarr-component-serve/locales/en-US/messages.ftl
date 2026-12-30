# Messages for angzarr-component-serve's errors. Each id is an error's code
# without the crate's name, which the build prefixes (coded_diagnostic::build);
# the variables are its args. What a component's registration or a listener is
# refused for has its own crate's message, never one here.

not-one-component = a program serves one aggregate, policy, projector, reactor or ingester, with nothing that upcasts for it: registered are { $registered }
no-place = ANGZARR_SOCKET is "{ $place }", where nothing can be served: it takes the absolute path of a socket, as /run/orders/orders.sock, or an IP address with a port, as 0.0.0.0:50051, and no host name
no-coordinator = ANGZARR_COORDINATOR_SOCKET is "{ $place }", where no coordinator can be: it takes the absolute path of the socket on which the coordinator beside this program serves, as /run/angzarr/coordinator/coordinator.sock
signal = the signals that stop the program cannot be heard: { $ext_err_txt }
