use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use angzarr_proto::v1 as pb;
use angzarr_proto::Any;
use angzarr_router::cpb;
use angzarr_router::cpb::CommandHandlerService;
use angzarr_router::Deadline;

use super::*;
use crate::fake_child::{self, aggregate, config, in_program, mode, sockets, with, Entry};
use crate::hooks::Hooks;
use crate::remote::is_retryable;
use angzarr_embedded_host_config::angzarr_yaml::variables::Given;
use test_dir::{OnPanic, TestDir, TestFile};

/// A [`TestDir`] for a host's sockets, given to its host as an
/// application's host gives its own: in `/tmp`, as the tests' own is
/// ([`sockets`]), not the temporary directory, so it is short enough to hold the
/// host's socket names whatever `$TMPDIR` is.
fn for_sockets(prefix: &str) -> TestDir {
    TestDir::under(Path::new("/tmp"), prefix, OnPanic::from_env())
}

fn command(aggregate: &str, type_url: &str) -> cpb::HandleCall {
    cpb::HandleCall {
        command: pb::CommandBook {
            cover: Some(pb::Cover {
                aggregate: aggregate.to_string(),
                ..Default::default()
            }),
            page: Some(pb::CommandPage {
                payload: Some(Any {
                    type_url: type_url.to_string(),
                    value: Default::default(),
                }),
                provenance: Some(pb::command_page::Provenance::Client(pb::ClientProvenance {
                    handling: None,
                })),
                ..Default::default()
            }),
        },
        ..Default::default()
    }
}

/// The events an accepted `response` answers. Panics on a refusal.
fn accepted_events(response: &cpb::HandleResponse) -> &[Any] {
    match &response.answer {
        Some(cpb::handle_response::Answer::Accepted(accepted)) => &accepted.events,
        other => panic!("accepted, not {other:?}"),
    }
}

/// A future run to its end on a runtime of its own (with its timer), as
/// the kernel's caller runs it: `handler.handle(&c).awaited()`.
trait Awaited: std::future::Future + Sized {
    fn awaited(self) -> Self::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(self)
    }
}

impl<F: std::future::Future> Awaited for F {}

fn player(mode: &str) -> Entry {
    aggregate("player", "player", mode)
}

fn started(aggregates: Vec<Entry>) -> Host {
    Host::start_blocking(config(aggregates)).expect("the host starts")
}

/// The fake's `pid-<n>` program version, from its descriptor.
fn pid_of(handler: &RemoteCommandHandler) -> String {
    handler.descriptor().program_version.clone()
}

/// Whether the process `pid-<n>` names is running (a zombie is not).
fn alive(pid: &str) -> bool {
    let pid = pid.strip_prefix("pid-").unwrap();
    crate::disk::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
        stat.rsplit_once(") ")
            .is_some_and(|(_, rest)| !rest.starts_with('Z'))
    })
}

/// Describe's descriptor is the handler's: its name, its kind.
#[test]
fn start_describes_each_remote_aggregate() {
    let host = started(vec![player(mode::SERVE)]);
    let handlers = host.handlers();
    assert_eq!(handlers.len(), 1);
    let handler = &handlers[0];
    assert_eq!(handler.descriptor().name, "player");
    let descriptor = handler.descriptor();
    assert_eq!(descriptor.name, "player");
    assert_eq!(
        angzarr_embedded::kind_of(&descriptor),
        pb::ComponentKind::Aggregate
    );
    assert!(descriptor.program_version.starts_with("pid-"));
    assert_eq!(
        format!("{handler:?}"),
        "RemoteCommandHandler { aggregate: \"player\", .. }"
    );
    assert_eq!(host.handler("player").unwrap().descriptor().name, "player");
    assert!(host.handler("table").is_none());
    host.shutdown_blocking();
}

/// Every aggregate the config names, each with its own child, in order; the
/// in-process ones are not launched and get no handler.
#[test]
fn in_process_aggregates_are_left_to_the_caller() {
    let host = started(vec![
        in_program("table"),
        player(mode::SERVE),
        aggregate("dealer", "dealer", mode::SERVE),
    ]);
    let names: Vec<String> = host
        .handlers()
        .iter()
        .map(|h| h.descriptor().name)
        .collect();
    assert_eq!(names, ["player", "dealer"]);
    let (player, dealer) = (
        host.handler("player").unwrap(),
        host.handler("dealer").unwrap(),
    );
    assert_ne!(pid_of(&player), pid_of(&dealer));
    host.shutdown_blocking();
}

/// `Handle` on the wire: the command reaches the child and its answer comes
/// back whole.
#[test]
fn a_command_round_trips_through_the_child() {
    let host = started(vec![player(mode::SERVE)]);
    let handler = host.handler("player").unwrap();
    let response = handler
        .handle(&command("player", "/test.seat.v1.SitDown"), Deadline::NONE)
        .awaited()
        .expect("dispatched");
    assert_eq!(accepted_events(&response), [fake_child::noted(0)]);
    assert_eq!(response.program_version, pid_of(&handler));
    host.shutdown_blocking();
}

/// The kernel may dispatch from inside its own tokio runtime: the call must
/// neither panic nor deadlock there.
#[test]
fn dispatch_works_inside_a_tokio_runtime() {
    let host = started(vec![player(mode::SERVE)]);
    let handler = host.handler("player").unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let response = runtime.block_on(async {
        handler
            .handle(&command("player", "/test.seat.v1.SitDown"), Deadline::NONE)
            .await
    });
    assert!(response.is_ok(), "{response:?}");
    host.shutdown_blocking();
}

/// A child's refusal is its OK answer, the typed refusal whole in the
/// refused arm (decision 14.124), never a status.
#[test]
fn a_refusal_comes_back_as_the_refused_answer() {
    let host = started(vec![player(mode::SERVE)]);
    let handler = host.handler("player").unwrap();
    let refused = handler
        .handle(&command("player", "/test.seat.v1.Refuse"), Deadline::NONE)
        .awaited()
        .expect("refused is an answer, not an error");
    assert_eq!(
        refused.answer,
        Some(cpb::handle_response::Answer::Refused(fake_child::refusal()))
    );
    assert_eq!(refused.program_version, pid_of(&handler));
    host.shutdown_blocking();
}

/// The handler start hands back reaches its child the moment start
/// returns: the supervisor, held right after telling start the child is up,
/// has published the child's connection already.
#[test]
fn a_handler_reaches_its_child_as_soon_as_start_returns() {
    let hold = Arc::new(tokio::sync::Notify::new());
    let hooks = Hooks {
        reported_up: Some(hold.clone()),
        ..Hooks::default()
    };
    let host = Host::start_with(config(vec![player(mode::SERVE)]), sockets(), hooks)
        .expect("the host starts");
    let answered = host
        .handler("player")
        .unwrap()
        .handle(&command("player", "/test.seat.v1.SitDown"), Deadline::NONE)
        .awaited();
    hold.notify_one();
    assert!(answered.is_ok(), "{answered:?}");
    host.shutdown_blocking();
}

/// A child that dies is unreachable, which is retryable; it is restarted,
/// as a new process, and the same handler reaches it.
#[test]
fn a_dead_child_is_retryable_then_restarted() {
    let host = started(vec![player(mode::SERVE)]);
    let handler = host.handler("player").unwrap();
    let first = pid_of(&handler);
    let died = handler
        .handle(&command("player", "/test.seat.v1.Die"), Deadline::NONE)
        .awaited()
        .expect_err("the child died mid-call");
    assert!(is_retryable(&died), "{died:?}");
    // The call reached the child and the child went away under it: not a
    // call that found no child, which would leave this one alive.
    assert_eq!(
        died.args
            .get(angzarr_proto::v1::reason_args::CAUSE)
            .map(String::as_str),
        Some(crate::remote::causes::BROKEN_OFF),
        "{died:?}"
    );

    // The second child coming up is awaited, not polled for: the
    // supervisor counts each child once its client is set. The timeout is
    // a safety net for a broken restart, never the way the test passes.
    let mut generations = handler.generations();
    let restarted = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(20), generations.wait_for(|n| *n >= 2))
                .await
                .map(|seen| seen.is_ok())
        });
    assert_eq!(restarted, Ok(true), "the child was restarted");
    let answered = handler
        .handle(&command("player", "/test.seat.v1.SitDown"), Deadline::NONE)
        .awaited()
        .expect("the restarted child answers");
    assert!(answered.program_version.starts_with("pid-"));
    assert_ne!(answered.program_version, first, "a new child answered");
    assert!(!alive(&first));
    host.shutdown_blocking();
}

/// child-protocol.md §8 (review r4 F6): a child that exits by itself is
/// restarted at once; the backoff is for a restart that fails. Its backoff
/// an hour here, a restart that waited it out would never come within the
/// test.
#[test]
fn a_child_that_exits_is_restarted_at_once() {
    let mut config = config(vec![player(mode::SERVE)]);
    config.supervision.initial_backoff_ms = AN_HOUR;
    config.supervision.max_backoff_ms = AN_HOUR;
    let host = Host::start_blocking(config).unwrap();
    let handler = host.handler("player").unwrap();
    let mut generations = handler.generations();
    handler
        .handle(&command("player", "/test.seat.v1.Die"), Deadline::NONE)
        .awaited()
        .expect_err("the child died mid-call");
    // Awaited, not polled for; the timeout is a safety net for a restart
    // that never comes.
    let restarted = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(20), generations.wait_for(|n| *n >= 2))
                .await
                .map(|seen| seen.is_ok())
        });
    assert_eq!(restarted, Ok(true), "the child was restarted at once");
    host.shutdown_blocking();
}

/// A supervision wait no test outlasts.
const AN_HOUR: std::num::NonZeroU64 = std::num::NonZeroU64::new(3_600_000).unwrap();

/// review r4 F23: a describe that never reached its child (its connection
/// refused or reset) has no reason of the child's to carry: it is the
/// host's own `describe-unreached`, the transport's text verbatim. Read as
/// a handler call's status is, it would be the router's unavailable key,
/// which names a stream a describe has none of, and could not be rendered.
#[test]
fn a_describe_that_never_reached_its_child_carries_the_transports_text() {
    let status = crate::remote::tests::refused_connection();
    assert_eq!(
        described_not("player", &status),
        HostError::DescribeUnreached {
            aggregate: "player".to_string(),
            ext_err_txt: "connection refused".to_string(),
        }
    );
}

/// A child that never answers fails the call retryably once the call
/// timeout passes, rather than blocking the caller; the child is left to
/// its supervisor.
#[test]
fn a_hung_child_times_out_retryably() {
    let mut config = config(vec![player(mode::SERVE)]);
    config.supervision.call_timeout_ms = 300u64.try_into().unwrap();
    let host = Host::start_blocking(config).unwrap();
    let handler = host.handler("player").unwrap();
    let started = Instant::now();
    let hung = handler
        .handle(&command("player", "/test.seat.v1.Hang"), Deadline::NONE)
        .awaited()
        .expect_err("timed out");
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert!(is_retryable(&hung), "{hung:?}");
    assert_eq!(
        hung.args
            .get(angzarr_proto::v1::reason_args::CAUSE)
            .map(String::as_str),
        Some(crate::remote::causes::TIMEOUT)
    );
    assert!(handler
        .handle(&command("player", "/test.seat.v1.SitDown"), Deadline::NONE)
        .awaited()
        .is_ok());
    host.shutdown_blocking();
}

/// Stdout ending is not the child ending: it keeps serving, the same
/// process. The fake closes stdout before it serves its first call, so the
/// end is already there when the call is made.
#[test]
fn stdout_ending_is_not_the_child_ending() {
    let host = started(vec![player(mode::CLOSES_STDOUT)]);
    let handler = host.handler("player").unwrap();
    for _ in 0..3 {
        let response = handler
            .handle(&command("player", "/test.seat.v1.SitDown"), Deadline::NONE)
            .awaited()
            .expect("still serving");
        assert_eq!(response.program_version, pid_of(&handler));
    }
    assert_eq!(
        host.shutdown_blocking(),
        vec![("player".to_string(), ChildExit::Exited(Some(0)))]
    );
}

/// The owner's ruling: the library reads no environment and
/// knows no well-known path for its sockets. They go where the host is
/// told: the directory its config names, the operator's word for the
/// deployment, else the one its host gives, the application's choice.
/// Neither is `/tmp` or `$XDG_RUNTIME_DIR` unless someone said so.
#[test]
fn the_sockets_go_in_the_configured_directory_else_the_given_one() {
    let (configured, given) = (Path::new("/run/a"), Path::new("/run/b"));
    assert_eq!(
        socket_dir(&crate::disk::real(), None, given),
        Ok(given.to_path_buf())
    );
    assert_eq!(
        socket_dir(&crate::disk::real(), Some(configured), given),
        Ok(configured.to_path_buf())
    );
}

/// The runtime directory the application's host reads
/// (`$XDG_RUNTIME_DIR`) is a socket directory only when it is absolute and
/// short enough to hold the socket names: a deep one is passed over, so
/// angzarr-app falls back to its short `/tmp` (F5's intent: a
/// socket path that fits, whatever the environment says).
#[test]
fn a_runtime_directory_too_deep_for_a_socket_is_passed_over() {
    let xdg = PathBuf::from("/run/user/1000");
    assert_eq!(runtime_socket_dir(Some(xdg.clone())), Some(xdg));
    assert_eq!(runtime_socket_dir(None), None);
    assert_eq!(
        runtime_socket_dir(Some(PathBuf::from("run/user/1000"))),
        None
    );
    let deep = PathBuf::from(format!("/{}", "d".repeat(80)));
    assert_eq!(runtime_socket_dir(Some(deep)), None);
    let path = SocketFile::fresh(crate::disk::given(), Path::new("/tmp")).unwrap();
    assert!(path.as_os_str().len() <= MAX_SOCKET_PATH);
}

/// A directory, configured or given, is used as given, up to the longest
/// that holds the host's socket names, and refused past it.
#[test]
fn a_socket_dir_too_long_is_refused() {
    let max = MAX_SOCKET_PATH - MAX_SOCKET_NAME;
    let fits = PathBuf::from(format!("/{}", "d".repeat(max - 1)));
    assert_eq!(
        socket_dir(&crate::disk::real(), Some(&fits), Path::new("/run")),
        Ok(fits.clone())
    );
    assert_eq!(
        socket_dir(&crate::disk::real(), None, &fits),
        Ok(fits.clone())
    );
    let worst = fits.join(format!("angzarr-{}-{}.sock", 4_194_304, u64::MAX));
    assert!(worst.as_os_str().len() <= MAX_SOCKET_PATH);
    let long = PathBuf::from(format!("/{}", "d".repeat(max)));
    let too_long = Err(HostError::SocketDirTooLong {
        dir: long.display().to_string(),
        max_bytes: max as u64,
    });
    assert_eq!(
        socket_dir(&crate::disk::real(), Some(&long), Path::new("/run")),
        too_long
    );
    assert_eq!(socket_dir(&crate::disk::real(), None, &long), too_long);
}

/// The refusal comes at start, before any child is launched, whether the
/// config named the directory or the host gave it.
#[test]
fn start_refuses_a_socket_dir_too_long() {
    let long = PathBuf::from(format!("/{}", "d".repeat(100)));
    let too_long = Some(HostError::SocketDirTooLong {
        dir: long.display().to_string(),
        max_bytes: (MAX_SOCKET_PATH - MAX_SOCKET_NAME) as u64,
    });
    let mut configured = config(vec![player(mode::SERVE)]);
    configured.supervision.socket_dir = Some(long.clone());
    assert_eq!(Host::start_blocking(configured).err(), too_long);
    let given = Host::launcher(
        config(vec![player(mode::SERVE)]),
        &long,
        crate::disk::given(),
        crate::TokioTime::new(),
    )
    .start();
    assert_eq!(fake_child::runtime().block_on(given).err(), too_long);
}

/// Why: a socket's path must fit where the child binds it, which is where
/// the host's filesystem places it, not how the host named it: a short
/// relative directory under a deep working directory is refused at start,
/// never left to a child that cannot serve. One the filesystem cannot place
/// at all (relative, with no working directory) fails its child's launch,
/// with the system's words, and no child is started.
#[test]
fn a_socket_dir_is_judged_where_the_hosts_filesystem_places_it() {
    let start = |fs: file_system::Os| {
        let launcher = Host::launcher(
            config(vec![player(mode::SERVE)]),
            "run",
            Arc::new(fs),
            crate::TokioTime::new(),
        );
        fake_child::runtime().block_on(launcher.start()).err()
    };
    let deep = PathBuf::from(format!("/{}", "d".repeat(MAX_SOCKET_DIR)));
    assert_eq!(
        start(file_system::Os::new(os::host(), &deep).unwrap()),
        Some(HostError::SocketDirTooLong {
            dir: "run".to_string(),
            max_bytes: MAX_SOCKET_DIR as u64,
        })
    );
    let gone = std::io::Error::from(std::io::ErrorKind::NotFound);
    let refused = start(file_system::Os::without_cwd(os::host(), gone));
    assert!(
        matches!(&refused, Some(HostError::NoSocketDir { dir, .. }) if dir == "run"),
        "{refused:?}"
    );
}

/// A child's socket is made in the directory the host was given, when its
/// config names none: the argument is where the sockets go, not a hint.
#[test]
fn a_childs_socket_is_in_the_directory_the_host_was_given() {
    let given = for_sockets("angzarr-given");
    let started = Host::launcher(
        config(vec![player(mode::SERVE)]),
        &*given,
        crate::disk::given(),
        crate::TokioTime::new(),
    )
    .start();
    let host = fake_child::runtime()
        .block_on(started)
        .expect("the host starts");
    assert_eq!(files_in(&given), 1, "its socket");
    host.shutdown_blocking();
}

/// Why: `/tmp` is anybody's, and a component in Rust serves on no socket in a folder that
/// others may enter: on a computer without a runtime directory none started. Each child
/// has a folder of its own there, which goes with its socket, also where its program is
/// ended at once. A socket in a private folder needs none.
#[test]
fn a_socket_in_an_open_directory_has_a_private_folder_of_its_own() {
    let given = for_sockets("angzarr-open");
    let mode = |dir: &Path| crate::disk::metadata(dir).unwrap().mode.unwrap();
    let set = |mode| file_system::Fs::set_permissions(&crate::disk::real(), &given, mode).unwrap();
    set(os::Mode::DIR);
    let fresh = || SocketFile::within(crate::disk::given(), &given).unwrap();
    let (one, other) = (fresh(), fresh());
    let (its, others) = (one.parent().unwrap(), other.parent().unwrap());
    assert_eq!(mode(its), os::Mode::from_bits(0o700));
    assert_eq!(its.parent(), Some(&*given));
    assert_ne!(its, others);
    let longest = MAX_SOCKET_NAME + given.as_os_str().len();
    assert!(one.as_os_str().len() <= longest);

    crate::disk::write(&*one, "").unwrap();
    one.remove();
    assert_eq!(files_in(&given), 1, "the other's");
    drop(other);
    assert_eq!(files_in(&given), 0);

    // The group is others too, and a component in Rust refuses it as it does `/tmp`.
    set(os::Mode::from_bits(0o770));
    assert_eq!(fresh().parent().unwrap().parent(), Some(&*given));

    set(os::Mode::from_bits(0o700));
    assert_eq!(fresh().parent(), Some(&*given));
}

/// Why: a program ends with the host that launched it, and knows it by this name. Were a
/// host's own not known, the program would go on for good; were another's taken for one, a
/// program of a pod would end as soon as its input did.
#[test]
fn a_childs_socket_is_known_by_its_name() {
    let given = for_sockets("angzarr-named");
    let fresh = SocketFile::fresh(crate::disk::given(), &given).unwrap();
    assert!(is_childs_socket(&fresh), "{}", fresh.display());
    let alone = private_folder(&crate::disk::real(), &given).unwrap();
    assert!(is_childs_socket(&alone.join(ALONE)), "{}", alone.display());
    // Never to change: a program is built apart from its host, and with another release of
    // angzarr. Under any other name it would outlive a host that is killed.
    let pid = std::process::id();
    let numbered = |path: &Path, end: &str| {
        let name = path.strip_prefix(&*given).unwrap().to_str().unwrap();
        let n = name.strip_prefix(&format!("angzarr-{pid}-")).unwrap();
        let n = n.strip_suffix(end).unwrap();
        assert!(n.parse::<u64>().is_ok(), "{name}");
    };
    numbered(&fresh, ".sock");
    numbered(&alone.join(ALONE), "/sock");
    for named in ["/tmp/angzarr-4711-0.sock", "/tmp/angzarr-4711-12/sock"] {
        assert!(is_childs_socket(Path::new(named)), "{named}");
    }
    let others = [
        "/run/angzarr/order.sock",
        "/run/angzarr/sock",
        "/run/angzarr-1/order.sock",
        "/run/angzarr-order-1.sock",
        "/run/angzarr-1-order.sock",
        "/run/angzarr-1-0/c.sock",
        "/run/angzarr-1-0",
        "/run/1-0.sock",
        "0.0.0.0:50051",
        "",
    ];
    for other in others {
        assert!(!is_childs_socket(Path::new(other)), "{other}");
    }
}

/// Why: a folder that is not there is made by the child, its own alone. The host makes none
/// in its place, which would be as open as the user's others are.
#[test]
fn a_socket_in_a_directory_that_is_not_there_waits_for_its_child() {
    let given = for_sockets("angzarr-absent");
    let absent = given.join("run");
    let socket = SocketFile::within(crate::disk::given(), &absent).unwrap();
    assert_eq!(socket.parent(), Some(&*absent));
    assert_eq!(files_in(&given), 0);
}

/// Why: a runtime directory that nobody may write in was told as a program that is not
/// installed, and the operator looked for that.
#[test]
fn a_directory_that_takes_no_socket_is_named_with_the_reason() {
    let given = for_sockets("angzarr-shut");
    let set = |mode| file_system::Fs::set_permissions(&crate::disk::real(), &given, mode).unwrap();
    set(os::Mode::from_bits(0o500));
    let (files, time) = (crate::disk::given(), crate::TokioTime::new());
    let started = Host::launcher(config(vec![player(mode::SERVE)]), &*given, files, time).start();
    let refused = fake_child::runtime().block_on(started).err();
    let refused = refused.expect("no socket, no child");
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&refused),
        "angzarr-embedded-host-no-socket-dir"
    );
    let told = refused.to_string();
    assert!(told.contains(&given.display().to_string()), "{told}");
    assert!(told.contains("Permission denied"), "{told}");
}

/// Why: what the operator named is his: his directory takes the sockets as it is, and a
/// child that finds it too open says so.
#[test]
fn a_configured_directory_is_taken_as_it_is() {
    for (is_configured, folders) in [(true, 0), (false, 1)] {
        let open = for_sockets("angzarr-open");
        let set = os::Mode::DIR;
        file_system::Fs::set_permissions(&crate::disk::real(), &open, set).unwrap();
        let mut config = config(vec![player(mode::SERVE)]);
        config.supervision.socket_dir = is_configured.then(|| open.to_path_buf());
        let (files, time) = (crate::disk::given(), crate::TokioTime::new());
        let started = Host::launcher(config, &*open, files, time).start();
        let host = fake_child::runtime().block_on(started).expect("it starts");
        let made = crate::disk::entries(&open).unwrap().into_iter();
        assert_eq!(made.filter(|made| made.is_dir()).count(), folders);
        host.shutdown_blocking();
        assert_eq!(files_in(&open), 0, "nothing is left");
    }
}

/// One rule, the config over the host: a directory angzarr.yaml names
/// takes the children's sockets, and the one the host gave takes none.
#[test]
fn a_configured_socket_dir_overrides_the_given_one() {
    let (configured, given) = (for_sockets("angzarr-conf"), for_sockets("angzarr-given"));
    let mut config = config(vec![player(mode::SERVE)]);
    config.supervision.socket_dir = Some(configured.to_path_buf());
    let started = Host::launcher(
        config,
        &*given,
        crate::disk::given(),
        crate::TokioTime::new(),
    )
    .start();
    let host = fake_child::runtime()
        .block_on(started)
        .expect("the host starts");
    assert_eq!(
        (files_in(&configured), files_in(&given)),
        (1, 0),
        "its socket where the config said"
    );
    host.shutdown_blocking();
}

/// A child's stdout is its own output, never read: chatter there, before
/// it serves or after, changes nothing.
#[test]
fn stdout_is_never_read() {
    let host = started(vec![player(mode::NOISY)]);
    assert!(host
        .handler("player")
        .unwrap()
        .handle(&command("player", "/test.seat.v1.SitDown"), Deadline::NONE)
        .awaited()
        .is_ok());
    host.shutdown_blocking();
}

/// The config's launch is what runs, and nothing is added to it: a program that does not
/// exist fails the start by its name.
#[test]
fn the_configured_launch_is_what_runs() {
    let mut player = player(mode::SERVE);
    player.1.launch = Some(vec!["/nonexistent/angzarr-player".to_string()]);
    assert_eq!(
        Host::start_blocking(config(vec![player])).err(),
        Some(HostError::Spawn {
            aggregate: "player".to_string(),
            program: "/nonexistent/angzarr-player".to_string(),
            kind: "NotFound".to_string(),
            ext_err_txt: std::io::Error::from_raw_os_error(libc::ENOENT).to_string(),
        })
    );
}

/// Why (review r4 F23): a launch that cannot start says why in the
/// system's words, not its error kind alone: a program that is there but
/// not executable fails its start with the system's text verbatim as
/// `ext_err_txt`, a third party's.
#[test]
fn a_launch_that_cannot_start_carries_the_systems_text() {
    use coded_diagnostic::Diagnostic;
    let dir = TestDir::new("angzarr-host-spawn");
    let program = dir.join("player");
    crate::disk::write(&program, "not a program").unwrap();
    let mut player = player(mode::SERVE);
    player.1.launch = Some(vec![program.display().to_string()]);
    let refused = Host::start_blocking(config(vec![player]))
        .err()
        .expect("refused");
    let text = std::io::Error::from_raw_os_error(libc::EACCES).to_string();
    let args: Vec<(&str, String)> = (refused.args().into_iter())
        .map(|(name, arg)| (name, format!("{arg:?}")))
        .collect();
    assert!(
        args.contains(&(
            "ext_err_txt",
            format!("{:?}", coded_diagnostic::Arg::from(text.as_str()))
        )),
        "{args:?}"
    );
}

/// Why (review r4 F23): a `Describe` that fails says why as the child
/// said it, not by its gRPC code alone: the child's reason and metadata
/// are the refusal's `cause`.
#[test]
fn a_failed_describe_carries_the_childs_reason() {
    use coded_diagnostic::Diagnostic;
    use fake_child::DESCRIBE_FAILS_ENV;
    let child = with(player(mode::SERVE), &[(DESCRIBE_FAILS_ENV, "TABLE_CLOSED")]);
    let (started, _sockets) = start_on_the_clock(child, 0);
    let refused = started.err().expect("the start fails");
    assert_eq!(refused.code(), "angzarr-embedded-host-describe");
    let cause = (refused.args().into_iter())
        .find(|(name, _)| *name == "cause")
        .map(|(_, cause)| format!("{cause:?}"))
        .expect("a cause");
    assert!(cause.contains("TABLE_CLOSED"), "{cause}");
    assert!(cause.contains("seats"), "{cause}");
}

/// A handler is named by its component, as its entry is, and found by the
/// aggregate its child says it owns: the two differ (`PlayerAggregate` owns
/// `player`).
#[test]
fn a_handler_is_named_by_its_component_and_found_by_its_aggregate() {
    let host = started(vec![aggregate("player", "PlayerAggregate", mode::SERVE)]);
    let handler = host.handler("player").expect("found by its aggregate");
    assert_eq!(handler.descriptor().name, "PlayerAggregate");
    assert_eq!(handler.aggregate(), "player");
    assert!(host.handler("PlayerAggregate").is_none());
    assert_eq!(
        host.shutdown_blocking(),
        vec![("PlayerAggregate".to_string(), ChildExit::Exited(Some(0)))]
    );
}

/// Why (component-options.md, component_name; child-protocol.md, section 7): an
/// entry names its component by its one name, whatever its kind, a child's as
/// an in-process one's. One whose child is another component would be told of,
/// exposed and stopped as what it is not. Named by its aggregate, it is refused.
#[test]
fn a_child_of_another_component_than_its_entry_is_refused() {
    use coded_diagnostic::Report;
    use fake_child::{kind, INPUT_ENV, KIND_ENV, NAME_ENV};
    for (fake, told) in [
        ("", "COMPONENT_KIND_AGGREGATE"),
        (kind::POLICY, "COMPONENT_KIND_POLICY"),
        (kind::PROJECTOR, "COMPONENT_KIND_PROJECTOR"),
    ] {
        let env = [
            (KIND_ENV, fake),
            (INPUT_ENV, "table"),
            (NAME_ENV, "agg-player"),
        ];
        let child = with(player(mode::SERVE), &env);
        let (started, _sockets) = start_on_the_clock(child, 0);
        let refused = started.err().expect(told);
        let key = "ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT";
        let why = Report::new(key).arg("component", "player");
        let why = why.arg("component_kind", told);
        assert_eq!(
            Report::of(&refused),
            why.arg("described_component", "agg-player")
        );
    }
}

/// A start that fails leaves no child behind: the aggregates that came up
/// before the failing one are stopped.
#[test]
fn a_failed_start_stops_the_children_it_started() {
    let tag = format!("failed-start-{}", std::process::id());
    let mut config = config(vec![
        aggregate("dealer", "dealer", mode::SERVE),
        player(mode::EXITS),
    ]);
    for aggregate in &mut config.components {
        aggregate.1.env.insert(TAG_ENV.to_string(), tag.clone());
    }
    assert!(Host::start_blocking(config).is_err());
    assert_eq!(
        running_with_tag(&tag),
        0,
        "a child outlived the failed start"
    );
}

/// Shutdown closes the child's stdin, and the child exits by itself.
#[test]
fn shutdown_closes_stdin_and_the_child_exits() {
    // The grace is far longer than any run takes, so the child's own exit
    // (`Exited`, never `Terminated`) is what ends the wait, however slowly
    // the machine runs the test.
    let mut config = config(vec![player(mode::SERVE)]);
    config.supervision.shutdown_grace_ms = 600_000;
    let host = Host::start_blocking(config).expect("the host starts");
    let pid = pid_of(&host.handler("player").unwrap());
    assert_eq!(
        host.shutdown_blocking(),
        vec![("player".to_string(), ChildExit::Exited(Some(0)))]
    );
    assert!(!alive(&pid));
}

/// A child that ignores its stdin's end is sent SIGTERM once the grace
/// runs out, and exits on it.
#[test]
fn a_child_ignoring_stdin_eof_is_terminated_after_the_grace() {
    let mut config = config(vec![player(mode::STUBBORN)]);
    config.supervision.shutdown_grace_ms = 300;
    let host = Host::start_blocking(config).unwrap();
    let pid = pid_of(&host.handler("player").unwrap());
    assert_eq!(
        host.shutdown_blocking(),
        vec![("player".to_string(), ChildExit::Terminated)]
    );
    assert!(!alive(&pid));
}

/// A child that ignores SIGTERM too is killed once its grace runs out.
#[test]
fn a_child_ignoring_sigterm_is_killed_after_its_grace() {
    let mut config = config(vec![player(mode::DEAF)]);
    config.supervision.shutdown_grace_ms = 200;
    config.supervision.terminate_grace_ms = 300;
    let host = Host::start_blocking(config).unwrap();
    let pid = pid_of(&host.handler("player").unwrap());
    let started = Instant::now();
    assert_eq!(
        host.shutdown_blocking(),
        vec![("player".to_string(), ChildExit::Killed)]
    );
    assert!(started.elapsed() >= Duration::from_millis(500));
    assert!(!alive(&pid));
}

/// Dropping the host stops its children as shutdown does, on the
/// supervisors' runtime once the drop has returned: each by its stdin's
/// end, not killed, as a dropped runtime would have it (kill_on_drop).
#[test]
fn dropping_the_host_stops_its_children() {
    let mark = TestFile::new("angzarr-host-drop", "eof");
    let mut player = player(mode::SERVE);
    player.1.env.insert(
        fake_child::EOF_MARK_ENV.to_string(),
        mark.display().to_string(),
    );
    let host = started(vec![player]);
    let pid = pid_of(&host.handler("player").unwrap());
    drop(host);
    let stopped = fake_child::eventually(Duration::from_secs(20), || !alive(&pid));
    assert!(stopped, "the child is stopped");
    assert!(
        crate::disk::exists(&mark),
        "the child exited on stdin's end"
    );
}

/// F19: a host's drop never waits for its children: it tells each
/// supervisor to stop its child and returns, so a host dropped on a
/// current-thread runtime (the host's own executor, ctxloom's daemon) does
/// not stall that runtime for a child's grace. The child, which outlives
/// its stdin's end, is still stopped, by SIGTERM past its grace, on the
/// runtime its supervisor runs on.
#[test]
fn dropping_the_host_does_not_wait_for_its_children() {
    let mut config = config(vec![player(mode::STUBBORN)]);
    config.supervision.shutdown_grace_ms = 3_000;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let host = runtime
        .block_on(Host::start(
            config,
            sockets(),
            crate::disk::given(),
            crate::TokioTime::new(),
        ))
        .expect("the host starts");
    let pid = pid_of(&host.handler("player").unwrap());
    let dropping = Instant::now();
    runtime.block_on(async move { drop(host) });
    assert!(
        dropping.elapsed() < Duration::from_millis(1_000),
        "the drop returned before the child's grace: {:?}",
        dropping.elapsed()
    );
    assert!(
        alive(&pid),
        "the child is stopped after the drop, not in it"
    );
    let stopped = runtime.block_on(async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while alive(&pid) && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        !alive(&pid)
    });
    assert!(stopped, "the supervisor stopped the child on its runtime");
}

/// F10: the host brings no runtime and no thread of its own: started on
/// the caller's current-thread runtime, every supervisor runs there, and
/// every thread the process gains is that runtime's (its blocking pool,
/// named as the caller named it), none the host's. Its child is reached
/// from that runtime, and stopped there.
#[test]
fn the_host_runs_on_the_callers_runtime() {
    let test = concat!(module_path!(), "::the_host_runs_on_the_callers_runtime");
    crate::alone::alone(test, host_on_the_callers_runtime);
}

/// The host of [`the_host_runs_on_the_callers_runtime`], in its own
/// process: every thread it gains is the caller's runtime's.
fn host_on_the_callers_runtime() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .thread_name("the-caller")
        .enable_all()
        .build()
        .unwrap();
    let threads_before = threads();
    let exits = runtime.block_on(async {
        let host = Host::launcher(
            config(vec![player(mode::SERVE)]),
            sockets(),
            crate::disk::given(),
            crate::TokioTime::new(),
        )
        .spawn_on(Arc::new(crate::TokioSpawn::current()))
        .start()
        .await
        .expect("the host starts on the caller's runtime");
        let answered = host
            .handler("player")
            .unwrap()
            .handle(&command("player", "/test.seat.v1.SitDown"), Deadline::NONE)
            .await;
        assert!(answered.is_ok(), "{answered:?}");
        let gained: Vec<String> = threads().difference(&threads_before).cloned().collect();
        assert!(
            gained.iter().all(|thread| thread.ends_with(":the-caller")),
            "the host started no thread: {gained:?}"
        );
        host.shutdown().await
    });
    assert_eq!(exits, [("player".to_string(), ChildExit::Exited(Some(0)))]);
}

/// A host awaited outside any tokio runtime and given no spawner has
/// nowhere to run its supervisors: refused, before any child starts.
#[test]
fn a_host_with_no_runtime_is_refused() {
    let refused = polled_outside_tokio(Host::start(
        config(vec![player(mode::SERVE)]),
        sockets(),
        crate::disk::given(),
        crate::TokioTime::new(),
    ));
    assert_eq!(refused.err(), Some(HostError::NoRuntime));
}

/// `future` run to its end on this thread, with no tokio runtime around it.
fn polled_outside_tokio<F: std::future::Future>(future: F) -> F::Output {
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    let mut future = std::pin::pin!(future);
    loop {
        if let std::task::Poll::Ready(done) = future.as_mut().poll(&mut cx) {
            return done;
        }
        std::thread::yield_now();
    }
}

/// The names of this process's threads, each with its id: what a host
/// that spawned a thread would add. A test counting them runs alone in its
/// process ([`crate::alone`]).
fn threads() -> std::collections::BTreeSet<String> {
    crate::disk::entries("/proc/self/task")
        .unwrap()
        .into_iter()
        .filter_map(|task| {
            let comm = crate::disk::read_to_string(task.join("comm")).ok()?;
            Some(format!(
                "{}:{}",
                task.file_name()?.to_string_lossy(),
                comm.trim()
            ))
        })
        .collect()
}

/// Why: the library principle (CLAUDE.md, IoC; the owner's
/// ruling): angzarr starts no task of its own. Each child's
/// supervisor, the copy of each of its streams the host routes into a
/// writer, and each task its gRPC channel keeps are handed to the spawner
/// the host gives, so the host decides where they run, and counts them.
/// One child, both its streams captured, is its supervisor and two copies,
/// three; its channel's connection is three more (tonic's connection and
/// request buffer, hyper's HTTP/2 connection); and each of the four
/// calls made by the time it is up, the readiness check that readies it,
/// the watches of its readiness and its liveness, and Describe, is two
/// (hyper's call, and the call's body,
/// which waits on a task of its own until the HTTP/2 connection opens its
/// stream). The runtime has one
/// worker, so the connection cannot open a stream while a call is being
/// sent and the count is exact. Stopping spawns none.
#[test]
fn supervisors_are_spawned_through_the_supplied_spawner() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("the test's runtime builds");
    let counting = crate::counted::Counting::on(runtime.handle().clone());
    let output = fake_child::Captured::default();
    let host = runtime
        .block_on(
            Host::launcher(
                config(vec![player(mode::NOISY)]),
                sockets(),
                crate::disk::given(),
                crate::TokioTime::new(),
            )
            .spawn_on(counting.clone())
            .output(Arc::new(output.clone()))
            .start(),
        )
        .expect("the host starts");
    let (supervision, connection, calls) = (3, 3, 4 * 2);
    assert_eq!(
        counting.spawned(),
        supervision + connection + calls,
        "its supervisor and the copies of its child's two streams, its channel's connection, and its four calls"
    );
    let exits = runtime.block_on(host.shutdown());
    assert_eq!(exits, [("player".to_string(), ChildExit::Exited(Some(0)))]);
    assert_eq!(
        counting.spawned(),
        supervision + connection + calls,
        "stopping spawns nothing"
    );
}

/// F13: each child's stdout and stderr go where the host's
/// [`ChildOutput`] routes them, by component and stream: a daemon whose
/// own stderr goes nowhere still gets its children's output, labelled.
/// The fake writes lines on both before it serves.
#[test]
fn a_childs_output_goes_where_the_host_routes_it() {
    let output = fake_child::Captured::default();
    let host = fake_child::runtime()
        .block_on(
            Host::launcher(
                config(vec![player(mode::NOISY)]),
                sockets(),
                crate::disk::given(),
                crate::TokioTime::new(),
            )
            .output(Arc::new(output.clone()))
            .start(),
        )
        .expect("the host starts");
    host.shutdown_blocking();
    let has = |stream, line: &str| {
        let line = line.to_string();
        let output = output.clone();
        fake_child::eventually(Duration::from_secs(20), move || {
            output.text("player", stream).contains(&line)
        })
    };
    assert!(has(Stream::Stdout, "Loading player..."), "{output:?}");
    assert!(has(Stream::Stderr, fake_child::NOISY_STDERR), "{output:?}");
    assert!(!output
        .text("player", Stream::Stdout)
        .contains(fake_child::NOISY_STDERR));
}

/// A child inherits the host's environment unless its entry says not to
/// (owner ruling: children inherit, as they always did): by default it
/// sees the host's `PATH`; with `inherit_env: false` its environment is its
/// `env` (and `ANGZARR_SOCKET`) alone, so it sees `PATH` only when `env`
/// passes it.
#[test]
fn a_child_inherits_the_hosts_environment_unless_its_entry_says_not_to() {
    assert!(
        std::env::var_os("PATH").is_some(),
        "the test process has a PATH"
    );
    let entry = "components: {player: {launch: [p]}}\n";
    let by_default = crate::config::parse(&crate::config::stamped(entry), "angzarr.yaml")
        .expect("the entry reads")
        .programs()[0]
        .launch
        .inherit_env;
    let cases = [
        ("by default", by_default, false, true),
        ("not inheriting", false, false, false),
        ("not inheriting, passed in env", false, true, true),
    ];
    for (case, inherit_env, passed, sees_path) in cases {
        let names = TestFile::new("angzarr-child-env", "names");
        let mut env = vec![(fake_child::ENV_LOG_ENV, names.display().to_string())];
        if passed {
            env.push(("PATH", "/passed".to_string()));
        }
        let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let mut child = with(player(mode::SERVE), &env);
        child.1.inherit_env = Some(inherit_env);
        let host = started(vec![child]);
        host.shutdown_blocking();
        let seen = crate::disk::read_to_string(&*names).expect("the child listed its environment");
        let seen: Vec<&str> = seen.lines().collect();
        assert!(seen.contains(&SOCKET_ENV), "{case}: {seen:?}");
        assert!(seen.contains(&fake_child::MODE_ENV), "{case}: {seen:?}");
        assert_eq!(seen.contains(&"PATH"), sees_path, "{case}: {seen:?}");
    }
}

/// Why: a child that is an application of angzarr's itself would take its parent's
/// settings for its own, and open its parent's store; so it inherits none that a setting
/// was read from, and what its entry's `env` says it is given all the same.
#[test]
fn a_child_does_not_inherit_the_variables_that_the_config_was_read_from() {
    for (passed, sees_path) in [(false, false), (true, true)] {
        let names = TestFile::new("angzarr-child-withheld", "names");
        let mut env = vec![(fake_child::ENV_LOG_ENV, names.display().to_string())];
        if passed {
            env.push(("PATH", "/passed".to_string()));
        }
        let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let mut child = with(player(mode::SERVE), &env);
        child.1.inherit_env = Some(true);
        let given = |variable: &str| Given {
            key: "store.path".to_string(),
            variable: variable.to_string(),
        };
        let time = crate::TokioTime::new();
        let config = config(vec![child]);
        let launcher = Host::launcher(config, "/tmp", crate::disk::given(), time);
        let launcher = launcher.read_from(Origins {
            given: ["PATH", "NOT_SET"].map(given).into(),
            ..Origins::default()
        });
        let host = fake_child::runtime().block_on(launcher.start());
        host.expect("the host starts").shutdown_blocking();
        let seen = crate::disk::read_to_string(&*names).expect("the child listed its environment");
        let seen: Vec<&str> = seen.lines().collect();
        assert!(seen.len() > 5, "it inherits the rest: {seen:?}");
        assert_eq!(seen.contains(&"PATH"), sees_path, "{seen:?}");
    }
}

/// How many files `dir` holds.
fn files_in(dir: &Path) -> usize {
    crate::disk::entries(dir).unwrap().len()
}

/// A supervisor of the fake child serving as "player", its sockets in
/// `sockets`.
fn fake_supervisor(sockets: &Path) -> Supervisor {
    Supervisor {
        aggregate: "player".to_string(),
        sidecar: false,
        launch: Launch {
            command: fake_child::launch(),
            env: std::collections::BTreeMap::from([
                (fake_child::MODE_ENV.to_string(), mode::SERVE.to_string()),
                (fake_child::NAME_ENV.to_string(), "player".to_string()),
            ]),
            dir: None,
            inherit_env: false,
        },
        supervision: config(Vec::new()).supervision,
        socket_dir: sockets.to_path_buf(),
        fs: crate::disk::given(),
        link: Arc::new(crate::remote::Link::default()),
        output: Arc::new(ToStderr),
        spawn: Arc::new(TokioSpawn::new(fake_child::runtime().handle().clone())),
        time: Arc::new(crate::TokioTime::new()),
        observer: crate::host::unobserved(),
        metrics: None,
        origins: Default::default(),
        children: Default::default(),
    }
}

/// Why: a library waits only on its host's time. A child's stop graces
/// (its stdin's end, then SIGTERM) are waited out on the host's time, not
/// tokio's: a host whose time has passed them stops a stubborn child at
/// once, however long the graces are, and the test sees both asked for.
/// Bounded: a stop waiting on tokio's ten minutes fails the test.
#[test]
fn a_childs_stop_graces_are_waited_on_the_hosts_time() {
    let sockets = for_sockets("angzarr-stop-time");
    let mut supervisor = fake_supervisor(&sockets);
    let stubborn = mode::STUBBORN.to_string();
    supervisor
        .launch
        .env
        .insert(fake_child::MODE_ENV.to_string(), stubborn);
    supervisor.supervision.shutdown_grace_ms = 600_000;
    supervisor.supervision.terminate_grace_ms = 600_000;
    let runtime = fake_child::runtime();
    let mut up = runtime
        .block_on(supervisor.come_up(std::future::pending()))
        .expect("it comes up");
    let time = Arc::new(fake_child::Virtual::new());
    supervisor.time = time.clone();
    let stopping = supervisor.stop_child(&mut up);
    let bounded = async { tokio::time::timeout(Duration::from_secs(20), stopping).await };
    let stopped = runtime.block_on(bounded);
    assert!(stopped.is_ok(), "the stop waited on tokio's time");
    let grace = Duration::from_millis(600_000);
    assert!(
        time.slept().ends_with(&[grace, grace]),
        "{:?}",
        time.slept()
    );
}

/// C-1203 (child-protocol.md section 5): a host told to stop while a child
/// is still starting stops it as it stops any child, its stdin's end first,
/// and answers how it ended: one killed outright keeps what it opened, and
/// its host would say that none ran. The stop is told as the supervisor
/// hears the child's first NOT_SERVING, so the child has started and is not
/// up, and it never comes up.
#[test]
fn a_child_stopped_as_it_starts_ends_on_its_stdins_end() {
    let sockets = for_sockets("angzarr-stop-starting");
    let mark = sockets.join("mark");
    let mut supervisor = fake_supervisor(&sockets);
    let not_serving = fake_child::health::NOT_SERVING;
    supervisor.launch.env.extend([
        (fake_child::HEALTH_ENV.to_string(), not_serving.to_string()),
        (
            fake_child::EOF_MARK_ENV.to_string(),
            mark.to_str().unwrap().to_string(),
        ),
    ]);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let stop = std::sync::Mutex::new(Some(stop));
    supervisor.observer = Arc::new(move |_: &str, event: &SupervisorEvent<'_>| {
        if matches!(event, SupervisorEvent::Starting(_)) {
            if let Some(stop) = stop.lock().unwrap().take() {
                stop.send(()).expect("the supervisor awaits its stop");
            }
        }
        Box::pin(std::future::ready(()))
    });
    let (up, _came_up) = tokio::sync::oneshot::channel();
    let ended = supervisor.run(stopped, up).awaited();
    assert_eq!(ended, ChildExit::Exited(Some(0)));
    let marked = crate::disk::read_to_string(&mark).expect("its stdin ended first");
    assert_eq!(marked.lines().count(), 1, "the one child");
}

/// A child's socket file goes with it however its supervision ends: a
/// child brought up and dropped (its supervision cancelled, or its
/// runtime dropped, mid-way) leaves none behind.
#[test]
fn a_dropped_child_leaves_no_socket_file() {
    let sockets = for_sockets("angzarr-sockets");
    let up = fake_supervisor(&sockets)
        .come_up(std::future::pending())
        .awaited()
        .expect("the child comes up");
    assert_eq!(files_in(&sockets), 1, "its socket");
    drop(up);
    assert_eq!(files_in(&sockets), 0);
}

/// A variable the tests set on a child to find it again.
const TAG_ENV: &str = "ANGZARR_FAKE_TAG";

/// How many running (not zombie) processes have `ANGZARR_FAKE_TAG=tag` in
/// their environment.
fn running_with_tag(tag: &str) -> usize {
    let wanted = format!("{TAG_ENV}={tag}");
    let Ok(entries) = crate::disk::entries("/proc") else {
        return 0;
    };
    entries
        .into_iter()
        .filter(|e| {
            let Some(pid) = e.file_name().and_then(|n| n.to_str()).map(str::to_string) else {
                return false;
            };
            pid.bytes().all(|b| b.is_ascii_digit())
                && alive(&format!("pid-{pid}"))
                && crate::disk::read(e.join("environ"))
                    .is_ok_and(|env| env.split(|&b| b == 0).any(|var| var == wanted.as_bytes()))
        })
        .count()
}

/// A valid descriptor of `kind` named "order": what angzarr-cli generates.
fn described(kind: pb::ComponentKind) -> pb::ComponentDescriptor {
    use pb::component_descriptor::Kind;
    let state = || {
        Some(pb::StateDescriptor {
            type_name: "orders.v1.OrderState".to_string(),
        })
    };
    let kind = match kind {
        pb::ComponentKind::Policy => Kind::Policy(pb::PolicyDescriptor {
            input_aggregates: vec!["order".to_string()],
            sends: Vec::new(),
            shared_facts: Vec::new(),
        }),
        pb::ComponentKind::Projector => Kind::Projector(pb::ProjectorDescriptor {
            input_aggregates: vec!["order".to_string()],
        }),
        _ => Kind::Aggregate(pb::AggregateDescriptor {
            aggregate: "order".to_string(),
            state: state(),
            ..pb::AggregateDescriptor::default()
        }),
    };
    pb::ComponentDescriptor {
        name: "order".to_string(),
        program_version: "1.4.2+build.7".to_string(),
        kind: Some(kind),
    }
}

/// `descriptor`'s policy part, for a test to change.
fn policy_of(descriptor: &mut pb::ComponentDescriptor) -> &mut pb::PolicyDescriptor {
    match descriptor.kind.as_mut() {
        Some(pb::component_descriptor::Kind::Policy(policy)) => policy,
        _ => panic!("a policy's descriptor"),
    }
}

/// C-0687, every row: each fault refused under its own reason, a valid
/// descriptor of every kind accepted, an aggregate's declaring no state among
/// them (decision 14.170).
#[test]
fn a_descriptor_that_fails_its_validation_is_refused_for_its_reason() {
    use pb::component_descriptor::Kind;
    use pb::ComponentKind::{Aggregate, Policy, Projector};
    for kind in [Aggregate, Policy, Projector] {
        assert_eq!(
            angzarr_embedded::validate_descriptor(&described(kind)),
            Ok(()),
            "{kind:?}"
        );
    }
    let mut stateless = described(Aggregate);
    if let Some(Kind::Aggregate(a)) = stateless.kind.as_mut() {
        a.state = None;
    }
    assert_eq!(angzarr_embedded::validate_descriptor(&stateless), Ok(()));
    let reason = |kind, fault: Fault| {
        let mut descriptor = described(kind);
        fault(&mut descriptor);
        angzarr_embedded::validate_descriptor(&descriptor)
            .err()
            .map(|r| coded_diagnostic::Diagnostic::code(&r).to_string())
    };
    type Fault = fn(&mut pb::ComponentDescriptor);
    let cases: [(pb::ComponentKind, Fault, &str); 7] = [
        (
            Aggregate,
            |d| d.program_version.clear(),
            "ANGZARR_REASON_MISSING_PROGRAM_VERSION",
        ),
        (
            Policy,
            |d| d.program_version.clear(),
            "ANGZARR_REASON_MISSING_PROGRAM_VERSION",
        ),
        (
            Aggregate,
            |d| d.kind = None,
            "ANGZARR_REASON_DESCRIPTOR_NO_KIND",
        ),
        // The upcaster arm is a sidecar's, never a business process's
        // (decision 14.155).
        (
            Aggregate,
            |d| {
                d.kind = Some(Kind::Upcaster(pb::UpcasterDescriptor {
                    component: "order".to_string(),
                    rules: Vec::new(),
                }));
            },
            "ANGZARR_REASON_DESCRIPTOR_NO_KIND",
        ),
        (
            Aggregate,
            |d| {
                if let Some(Kind::Aggregate(a)) = d.kind.as_mut() {
                    a.aggregate.clear();
                }
            },
            "ANGZARR_REASON_DESCRIPTOR_NO_AGGREGATE",
        ),
        (
            Policy,
            |d| policy_of(d).input_aggregates.clear(),
            "ANGZARR_REASON_NO_INPUT_AGGREGATE",
        ),
        (
            Projector,
            |d| {
                if let Some(Kind::Projector(p)) = d.kind.as_mut() {
                    p.input_aggregates.clear();
                }
            },
            "ANGZARR_REASON_NO_INPUT_AGGREGATE",
        ),
    ];
    for (kind, fault, expected) in cases {
        assert_eq!(reason(kind, fault).as_deref(), Some(expected), "{kind:?}");
    }
}

/// A host dropped inside a current-thread runtime stops its children
/// there, as it does anywhere: its drop asks nothing of the runtime it is
/// dropped on, and its supervisors stop the children on theirs.
#[test]
fn a_host_dropped_on_a_current_thread_runtime_stops_its_children() {
    let host = started(vec![player(mode::SERVE)]);
    let pid = pid_of(&host.handler("player").unwrap());
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async move { drop(host) });
    assert!(fake_child::eventually(Duration::from_secs(20), || !alive(
        &pid
    )));
}

/// A restarted child is registered by its new descriptor only if it is
/// the same component: its kind (its name the registry holds it to), and for a
/// policy or projector its inputs, which its registration routes by. An
/// aggregate may change anything else (its program version, its state).
#[test]
fn a_restarted_child_must_describe_the_same_component() {
    use pb::component_descriptor::Kind;
    use pb::ComponentKind::{Aggregate, Policy, Projector};
    let same = |first: &_, again: &_| same_component("order", first, again).is_ok();
    let aggregate = described(Aggregate);
    let rebuilt = pb::ComponentDescriptor {
        program_version: "1.5.0".to_string(),
        kind: Some(Kind::Aggregate(pb::AggregateDescriptor {
            aggregate: "order".to_string(),
            state: None,
            ..pb::AggregateDescriptor::default()
        })),
        ..aggregate.clone()
    };
    assert!(same(&aggregate, &rebuilt));
    let rekinded = described(Policy);
    assert!(!same(&aggregate, &rekinded));

    let policy = described(Policy);
    let rebuilt = pb::ComponentDescriptor {
        program_version: "1.5.0".to_string(),
        ..policy.clone()
    };
    assert!(same(&policy, &rebuilt));
    let mut resourced = policy.clone();
    policy_of(&mut resourced).input_aggregates = vec!["cart".to_string()];
    assert!(!same(&policy, &resourced));

    let projector = described(Projector);
    let more = pb::ComponentDescriptor {
        kind: Some(Kind::Projector(pb::ProjectorDescriptor {
            input_aggregates: vec!["order".to_string(), "cart".to_string()],
        })),
        ..projector.clone()
    };
    assert!(same(&projector, &projector.clone()));
    assert!(!same(&projector, &more));
}

/// A restarted child describing another component is not registered, and
/// leaves its component's registration as it was: the host refuses it
/// ([`HostError::DescriptorChanged`]); one the registry refuses is
/// [`HostError::Register`]. The first child's is taken as it is.
#[test]
fn a_child_described_again_is_refused_unless_the_registry_takes_it() {
    let supervisor = |sidecar| Supervisor {
        aggregate: "order".to_string(),
        sidecar,
        launch: Launch {
            command: vec!["true".to_string()],
            env: Default::default(),
            dir: None,
            inherit_env: false,
        },
        supervision: Supervision::default(),
        socket_dir: PathBuf::from("/tmp"),
        fs: crate::disk::given(),
        link: Arc::new(crate::remote::Link::default()),
        output: Arc::new(ToStderr),
        spawn: Arc::new(TokioSpawn::new(fake_child::runtime().handle().clone())),
        time: Arc::new(crate::TokioTime::new()),
        observer: crate::host::unobserved(),
        metrics: None,
        origins: Default::default(),
        children: Default::default(),
    };
    let order = supervisor(false);
    let first = described(pb::ComponentKind::Aggregate);
    assert_eq!(order.registered_by(&first, true), Ok(()));
    assert_eq!(order.link.registered().descriptor, first);
    let another = described(pb::ComponentKind::Policy);
    assert_eq!(
        order.registered_by(&another, false),
        Err(HostError::DescriptorChanged {
            aggregate: "order".to_string(),
            registered: "COMPONENT_KIND_AGGREGATE".to_string(),
            described: "COMPONENT_KIND_POLICY".to_string(),
        })
    );
    assert_eq!(order.link.registered().descriptor, first, "the old kept");

    let mut registry = Registry::new();
    let description = registry
        .described_handler(
            "order",
            RemoteCommandHandler::new(
                "order".to_string(),
                first.clone(),
                order.link.clone(),
                (Duration::from_millis(1), Arc::new(crate::TokioTime::new())),
            ),
            first.clone(),
        )
        .unwrap();
    order.link.registered().description = Some(description);
    let unversioned = pb::ComponentDescriptor {
        program_version: String::new(),
        ..first.clone()
    };
    let refused = order.registered_by(&unversioned, false);
    assert!(
        matches!(&refused, Err(HostError::Register { cause }) if coded_diagnostic::Diagnostic::code(cause) == "ANGZARR_REASON_MISSING_PROGRAM_VERSION"),
        "{refused:?}"
    );
    assert_eq!(order.link.registered().descriptor, first, "the old kept");
    let rebuilt = pb::ComponentDescriptor {
        program_version: "1.5.0".to_string(),
        ..first.clone()
    };
    assert_eq!(order.registered_by(&rebuilt, false), Ok(()));
    assert_eq!(order.link.registered().descriptor, rebuilt);
    assert_eq!(
        registry.catalog().program_version("order").as_deref(),
        Some("1.5.0")
    );

    let sidecar = supervisor(true);
    assert_eq!(sidecar.registered_by(&another, false), Ok(()));
    assert_eq!(
        sidecar.link.registered().descriptor,
        pb::ComponentDescriptor::default(),
        "a sidecar is not described"
    );
}

/// The child's stdout is drained from its launch, before it is ready,
/// described and registered: a child writing more there than a pipe holds
/// before it serves (the fake's flood) comes up, where one left undrained
/// would block on its write and never answer. Bounded: a host that never
/// starts fails the test, never hangs it.
#[test]
fn stdout_is_drained_from_the_launch() {
    let mut config = config(vec![player(mode::FLOOD)]);
    config.supervision.call_timeout_ms = 5_000u64.try_into().unwrap();
    let (started, start) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = started.send(Host::start_blocking(config).map(|host| host.shutdown_blocking()));
    });
    let exits = start
        .recv_timeout(Duration::from_secs(30))
        .expect("start returns")
        .expect("the flooding child comes up");
    assert_eq!(exits, [("player".to_string(), ChildExit::Exited(Some(0)))]);
}

/// Every child's health is watched, not a sidecar's alone: a described
/// child that turns NOT_SERVING (a readiness probe failing, a child
/// wedged enough to say so) is down, its calls failing retryably, keyed
/// `not-serving`, without reaching it; once it turns SERVING again it is
/// up. It is the same process throughout: health is not its exit. Each
/// turn is forced through the fake's control socket, and the supervisor's
/// acting on it awaited, never polled for.
#[test]
fn a_described_child_is_up_only_while_its_health_reports_serving() {
    use fake_child::CONTROL_ENV;
    let socket = TestFile::new("angzarr-dctl", "c.sock");
    let control = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let player = with(
        player(mode::SERVE),
        &[(CONTROL_ENV, socket.to_str().unwrap())],
    );
    let (applied, acted) = mpsc::channel();
    let hooks = Hooks {
        applied: Some(applied),
        ..Hooks::default()
    };
    let host = Host::start_with(config(vec![player]), sockets(), hooks).expect("the host starts");
    let (mut fake, _) = control.accept().unwrap();
    let _ = crate::disk::remove_file(&socket);
    let handler = host.handler("player").unwrap();
    let pid = pid_of(&handler);
    let sit = || {
        handler
            .handle(&command("player", "/test.seat.v1.SitDown"), Deadline::NONE)
            .awaited()
    };
    let mut turned = |status: &[u8]| {
        use std::io::Write;
        fake.write_all(status).unwrap();
        acted.recv_timeout(Duration::from_secs(20))
    };

    assert_eq!(
        acted.recv_timeout(Duration::from_secs(20)),
        Ok(true),
        "came up"
    );
    assert!(sit().is_ok());
    assert_eq!(turned(b"0"), Ok(false), "turned NOT_SERVING");
    let down = sit().expect_err("not delivered");
    assert!(is_retryable(&down), "{down:?}");
    assert_eq!(
        down.args
            .get(angzarr_proto::v1::reason_args::CAUSE)
            .map(String::as_str),
        Some(crate::remote::causes::NOT_SERVING)
    );
    assert_eq!(turned(b"1"), Ok(true), "turned SERVING");
    assert!(sit().is_ok());
    assert_eq!(pid_of(&handler), pid, "the same child");
    host.shutdown_blocking();
}

/// Stopping a child ends the host's own health watch first: a child that
/// lets its calls in flight finish before it exits (the fake, gracefully)
/// is not held up by the watch, and exits on its stdin's end within the
/// grace.
#[test]
fn a_graceful_child_is_not_held_up_by_the_hosts_health_watch() {
    let host = started(vec![player(mode::GRACEFUL)]);
    assert_eq!(
        host.shutdown_blocking(),
        [("player".to_string(), ChildExit::Exited(Some(0)))]
    );
}

// ---------------------------------------------------------------------
// Supervision: the periodic health check, the grace and the restart limit
// (the child protocol's section 8, decision 14.63;
// parity/host/supervision.feature). The supervisor's clock is the test's:
// each check is the test moving it on by the interval (and, for a child
// that answers no check, by the deadline), never a wait.

const INTERVAL: Duration = Duration::from_millis(1_000);
const DEADLINE: Duration = Duration::from_millis(100);

/// `duration` as a supervision value: whole milliseconds, never 0.
fn millis(duration: Duration) -> std::num::NonZeroU64 {
    std::num::NonZeroU64::new(duration.as_millis() as u64).expect("not 0")
}
const GRACE_MS: u64 = 1_500;

/// What a host measured and logged of its child.
struct Seen {
    metrics: Arc<angzarr_embedded::angzarr_ports::metrics::Recorder>,
    logged: angzarr_embedded::testing::Logged,
}

impl Seen {
    /// How its business logic was lost, in order, as its host measured it.
    fn losses(&self) -> Vec<String> {
        self.metrics.losses("player")
    }

    /// What its supervisor logged of its child: each line's level and its reason.
    fn lines(&self) -> Vec<(String, Option<String>)> {
        let lines = self.logged.of(angzarr_embedded::log::CHILD);
        let of = |line: &angzarr_embedded::testing::LoggedEvent| {
            assert_eq!(line.field("component"), Some("player"), "{line:?}");
            let reason = line.field(angzarr_embedded::log::REASON);
            (line.level.to_string(), reason.map(str::to_string))
        };
        lines.iter().map(of).collect()
    }
}

/// A host of `player` whose supervisor runs on a clock the test moves,
/// its check interval [`INTERVAL`], its deadline [`DEADLINE`], its grace
/// [`GRACE_MS`] and its restart limit `limit`, telling the test each
/// verdict it reaches. Its sockets are in a directory of its own.
struct OnTheClock {
    host: Host,
    clock: Arc<crate::clock::ManualClock>,
    judged: mpsc::Receiver<crate::vitals::Verdict>,
    /// Why each child launched again did not come up, once it is stopped.
    relaunch_failed: mpsc::Receiver<HostError>,
    /// Why each running child that breaks the protocol was stopped.
    misconfigured: mpsc::Receiver<HostError>,
    /// Each time the supervisor published (`true`) or withdrew its child.
    applied: mpsc::Receiver<bool>,
    /// The delay before each restart for liveness, as the supervisor
    /// begins to wait it out.
    delays: mpsc::Receiver<Duration>,
    /// What the host measured.
    metrics: Arc<angzarr_embedded::angzarr_ports::metrics::Recorder>,
    /// What its supervisor logged.
    logged: angzarr_embedded::testing::Logged,
    sockets: TestDir,
}

impl OnTheClock {
    fn start(player: Entry, limit: u32) -> OnTheClock {
        OnTheClock::resetting(player, limit, Duration::from_secs(3_600))
    }

    /// [`OnTheClock::start`], its restart count clearing after `reset`
    /// healthy.
    fn resetting(player: Entry, limit: u32, reset: Duration) -> OnTheClock {
        OnTheClock::configured(player, limit, |config| {
            config.supervision.unhealthy_reset_ms = reset.as_millis() as u64;
        })
    }

    /// [`OnTheClock::start`], its config then `adjusted`.
    fn configured(
        player: Entry,
        limit: u32,
        adjusted: impl FnOnce(&mut crate::config::HostConfig),
    ) -> OnTheClock {
        OnTheClock::hooked(player, limit, adjusted, Hooks::default())
    }

    /// [`OnTheClock::configured`], its supervisor also held or told
    /// where `more` says. Its restart backoff's jitter is drawn at the
    /// middle of its range: each delay as the backoff has it, no more and
    /// no less.
    fn hooked(
        player: Entry,
        limit: u32,
        adjusted: impl FnOnce(&mut crate::config::HostConfig),
        more: Hooks,
    ) -> OnTheClock {
        OnTheClock::drawing(player, limit, adjusted, more, 0.5)
    }

    /// [`OnTheClock::hooked`], its restart backoff's jitter drawn `draw`
    /// every time, given as a host gives its randomness.
    fn drawing(
        player: Entry,
        limit: u32,
        adjusted: impl FnOnce(&mut crate::config::HostConfig),
        more: Hooks,
        draw: f64,
    ) -> OnTheClock {
        let sockets = for_sockets("angzarr-sockets");
        let mut config = config(vec![player]);
        config.supervision.unhealthy_reset_ms = 3_600_000;
        config.supervision.health_check_interval_ms = millis(INTERVAL);
        config.supervision.health_check_deadline_ms = millis(DEADLINE);
        config.supervision.unhealthy_grace_ms = GRACE_MS;
        config.supervision.unhealthy_restart_limit = limit;
        // The parity fixture names no failure threshold but where a
        // scenario gives one (C-1202): one failure is down.
        config.supervision.liveness_failure_threshold = std::num::NonZeroU32::MIN;
        adjusted(&mut config);
        let clock = crate::clock::ManualClock::drawing(draw);
        let (judge, judged) = mpsc::channel();
        let (fail, relaunch_failed) = mpsc::channel();
        let (misconfigure, misconfigured) = mpsc::channel();
        let (apply, applied) = mpsc::channel();
        let (delay, delays) = mpsc::channel();
        let metrics = Arc::new(angzarr_embedded::angzarr_ports::metrics::Recorder::new());
        let logged = angzarr_embedded::testing::Logged::new();
        let hooks = Hooks {
            metrics: Some(metrics.clone()),
            logged: Some(logged.clone()),
            clock: Some(clock.clone()),
            judged: Some(judge),
            relaunch_failed: Some(fail),
            misconfigured: Some(misconfigure),
            applied: Some(apply),
            restart_delayed: Some(delay),
            ..more
        };
        let host = Host::start_with(config, &sockets, hooks).expect("the host starts");
        OnTheClock {
            host,
            clock,
            judged,
            relaunch_failed,
            misconfigured,
            applied,
            delays,
            metrics,
            logged,
            sockets,
        }
    }

    /// What its host measures and logs of its child, its host's stop included.
    fn seen(&self) -> Seen {
        Seen {
            metrics: Arc::clone(&self.metrics),
            logged: self.logged.clone(),
        }
    }

    /// The supervisor's delay before its restart for liveness, waited out
    /// on the clock: what it was.
    fn restarted(&self) -> Duration {
        let delay = (self.delays)
            .recv_timeout(Duration::from_secs(20))
            .expect("the supervisor waits before its restart");
        self.clock.advance(delay);
        delay
    }

    /// One check: the interval passes, and, for a child that does not
    /// `answer`, the check's deadline; the verdict on what it found.
    fn check(&self, answer: bool) -> crate::vitals::Verdict {
        self.clock.advance_ending(INTERVAL);
        if !answer {
            self.clock.advance_ending(DEADLINE);
        }
        self.verdict()
    }

    /// The next time the supervisor publishes (`true`) or withdraws its
    /// child.
    fn applied(&self) -> bool {
        self.applied
            .recv_timeout(Duration::from_secs(20))
            .expect("the supervisor acted on its child's health")
    }

    /// The next verdict the supervisor reaches.
    fn verdict(&self) -> crate::vitals::Verdict {
        self.judged
            .recv_timeout(Duration::from_secs(20))
            .expect("the supervisor judged the child's health")
    }

    fn handler(&self) -> RemoteCommandHandler {
        self.host.handler("player").unwrap()
    }

    /// Whether its socket directory empties, within a guard against a hang.
    fn no_sockets(&self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(300);
        while files_in(&self.sockets) > 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        files_in(&self.sockets) == 0
    }

    /// Awaits the `n`th child coming up.
    fn came_up(&self, n: u64) {
        let mut generations = self.handler().generations();
        let up = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(20), generations.wait_for(|g| *g >= n))
                    .await
                    .map(|seen| seen.is_ok())
            });
        assert_eq!(up, Ok(true), "child {n} came up");
    }

    fn sit(&self) -> Result<cpb::HandleResponse, angzarr_router::error::CodedError> {
        self.handler()
            .handle(&command("player", "/test.seat.v1.SitDown"), Deadline::NONE)
            .awaited()
    }
}

/// Why: a computer's clock is set, by an operator, NTP or a sleep. Read as
/// time that passed, an hour more would end a child's grace at once, and an
/// hour less would never. Here the grace runs through both: at 1100 and
/// 2200 ms of checks the child is down, and at 3300 ms it is restarted.
#[test]
fn a_clock_set_forward_and_back_moves_no_childs_grace() {
    use crate::vitals::Verdict;
    let wedge = scratch("wedge-set");
    let supervised = OnTheClock::start(
        with(
            player(mode::SERVE),
            &[(fake_child::CHECK_HANG_ENV, wedge.to_str().unwrap())],
        ),
        3,
    );
    supervised.clock.set_ahead(Duration::from_secs(3_600));
    assert_eq!(supervised.check(true), Verdict::Up, "a healthy child");
    crate::disk::write(&wedge, "").unwrap();
    assert_eq!(supervised.check(false), Verdict::Down, "1100 ms");
    supervised.clock.set_ahead(Duration::from_secs(7_200));
    assert_eq!(supervised.check(false), Verdict::Down, "2200 ms");
    supervised.clock.set_ahead(Duration::ZERO);
    assert_eq!(supervised.check(false), Verdict::Restart, "3300 ms");
    crate::disk::remove_file(&wedge).unwrap();
    supervised.restarted();
    supervised.came_up(2);
    supervised.host.shutdown_blocking();
}

/// A path for a test's file, `tag`, in a directory of its own, removed
/// with it when the guard drops.
fn scratch(tag: &str) -> TestFile {
    TestFile::new("angzarr-host", tag)
}

/// `error`'s `cause`.
fn cause(error: &angzarr_router::error::CodedError) -> Option<&str> {
    (error.args)
        .get(angzarr_proto::v1::reason_args::CAUSE)
        .map(String::as_str)
}

/// A healthy child is checked every interval, and answers; it is the same
/// child throughout (C-0763).
#[test]
fn a_healthy_child_is_checked_every_interval() {
    use crate::vitals::Verdict;
    let supervised = OnTheClock::start(player(mode::SERVE), 3);
    let pid = pid_of(&supervised.handler());
    for _ in 0..3 {
        assert_eq!(supervised.check(true), Verdict::Up);
    }
    let answered = supervised.sit().expect("the child answers");
    assert_eq!(answered.program_version, pid, "the same child");
    supervised.host.shutdown_blocking();
}

/// A child that answers no check, its health watch still SERVING, is down
/// from its first unanswered check, its calls failing retryably without
/// reaching it, and restarted at the first check past its grace; the new
/// child answers (C-0764). It is wedged once it is up: one wedged from its
/// start never answers the check that readies it.
#[test]
fn a_wedged_child_is_restarted_once_its_grace_has_passed() {
    use crate::vitals::Verdict;
    let wedge = scratch("wedge");
    let supervised = OnTheClock::start(
        with(
            player(mode::SERVE),
            &[(fake_child::CHECK_HANG_ENV, wedge.to_str().unwrap())],
        ),
        3,
    );
    crate::disk::write(&wedge, "").unwrap();
    let first = pid_of(&supervised.handler());
    assert_eq!(supervised.check(false), Verdict::Down, "1100 ms");
    let down = supervised.sit().expect_err("not sent");
    assert!(is_retryable(&down), "{down:?}");
    assert_eq!(cause(&down), Some(crate::remote::causes::NOT_SERVING));
    assert_eq!(supervised.check(false), Verdict::Down, "2200 ms");
    assert_eq!(supervised.check(false), Verdict::Restart, "3300 ms");
    crate::disk::remove_file(&wedge).unwrap();
    supervised.restarted();
    supervised.came_up(2);
    let answered = supervised.sit().expect("the new child answers");
    assert_ne!(answered.program_version, first, "a new child answered");
    assert!(!alive(&first));
    let seen = supervised.seen();
    supervised.host.shutdown_blocking();
    // MANAGE-MEASURE-005: one loss, and the stop that the host asked for is none.
    assert_eq!(seen.losses(), ["unhealthy"]);
}

/// A `player` told by a control socket what to do ([`fake_child::CONTROL_ENV`]), its
/// restart limit 0: restarted once for its health, it would be given up.
fn controlled(more: Hooks) -> (OnTheClock, std::os::unix::net::UnixStream) {
    let socket = scratch("closed.sock");
    let control = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let child = with(
        player(mode::SERVE),
        &[(fake_child::CONTROL_ENV, socket.to_str().unwrap())],
    );
    let supervised = OnTheClock::hooked(child, 0, |_| {}, more);
    let (fake, _) = control.accept().unwrap();
    (supervised, fake)
}

/// The order of C-2440 that lost an innocent event a try, forced: a call broke off as the
/// connection ended, and the next are made before the supervisor has seen anything, while
/// the process still takes connections, as an ending one does for a moment. They do not
/// arrive, which is no try.
///
/// Why: dialled anew by the call itself, one would reach the process in its last
/// milliseconds and break off with nothing else open there, which counts.
// @spec BUS-STUCK-007
#[test]
fn a_call_after_the_connection_ended_is_not_sent_into_what_is_left_of_the_process() {
    use std::io::{Read, Write};
    let hold = Arc::new(tokio::sync::Notify::new());
    let (supervised, mut fake) = controlled(Hooks {
        reported_up: Some(hold.clone()),
        ..Hooks::default()
    });
    let handler = supervised.handler();
    let open = std::thread::spawn(move || {
        let hangs = command("player", "/test.seat.v1.Hang");
        handler.handle(&hangs, Deadline::NONE).awaited()
    });
    let mut said = [0];
    fake.read_exact(&mut said).unwrap();
    assert_eq!(said, [fake_child::HUNG], "the first call is open");
    fake.write_all(&[fake_child::CLOSE]).unwrap();
    let broke_off = open.join().unwrap().expect_err("its connection ended");
    assert_eq!(cause(&broke_off), Some(crate::remote::causes::BROKEN_OFF));

    // A channel that dials by itself does so once it has met the end, at the second.
    for next in 1..=3 {
        let next = supervised.sit().expect_err(&format!("{next}: not sent"));
        assert_eq!(cause(&next), Some(crate::remote::causes::TRANSPORT));
    }
    hold.notify_one();
    supervised.host.shutdown_blocking();
}

/// child-protocol.md section 8: HTTP/2 closes a connection by itself, as after many calls
/// whose time ran out, and the child lives on. It is connected to again, each time, the
/// same process, which is not restarted, nor any nearer to its restart limit.
///
/// Why: its health was not asked on a new connection, so its component stayed out of work
/// for good, while its checks went on passing.
#[test]
fn a_living_child_whose_connection_closed_is_connected_to_again() {
    use crate::vitals::Verdict;
    use std::io::Write;
    let (supervised, mut fake) = controlled(Hooks::default());
    let first = pid_of(&supervised.handler());
    assert!(supervised.applied(), "published as it came up");
    for round in 1..=4 {
        fake.write_all(&[fake_child::CLOSE]).unwrap();
        assert!(!supervised.applied(), "{round}: withdrawn");
        let poll = crate::config::Supervision::default().start_poll_ms;
        supervised
            .clock
            .advance_ending(Duration::from_millis(poll.get()));
        assert!(supervised.applied(), "{round}: published");
        let answered = supervised.sit().expect("it answers again");
        assert_eq!(answered.program_version, first, "{round}: the same child");
        assert_eq!(supervised.check(true), Verdict::Up, "{round}");
    }
    let seen = supervised.seen();
    supervised.host.shutdown_blocking();
    assert_eq!(seen.losses(), [""; 0], "it was there throughout");
}

/// child-protocol.md section 8: a running child is checked every interval, whatever becomes
/// of its connection meanwhile. Connected to again, it is asked when it would have been.
///
/// Why: a check that began a whole interval anew with each connection never came to a child
/// whose connections end sooner than that, and what only a check finds was never found.
#[test]
fn a_child_connected_to_again_is_checked_when_it_was_due() {
    use crate::vitals::Verdict;
    use std::io::Write;
    let (supervised, mut fake) = controlled(Hooks::default());
    assert!(supervised.applied(), "published as it came up");
    fake.write_all(&[fake_child::CLOSE]).unwrap();
    assert!(!supervised.applied(), "withdrawn");
    let poll = crate::config::Supervision::default().start_poll_ms;
    let poll = Duration::from_millis(poll.get());
    supervised.clock.advance_ending(poll);
    assert!(supervised.applied(), "published");
    supervised.clock.advance_ending(INTERVAL - poll);
    assert_eq!(supervised.verdict(), Verdict::Up, "one interval in all");
    supervised.host.shutdown_blocking();
}

/// child-protocol.md section 8: a server may let no connection grow older than so much, as
/// [`Listener`](angzarr_coordinator_grpc::Listener) does by default. The child is
/// connected to again each time, the same process.
///
/// Why: it waits for what is open to end, and the host's health watches never do. A host
/// that waited for the closing would send every call in vain, and end a healthy child.
#[test]
fn a_child_that_lets_no_connection_grow_old_is_connected_to_again() {
    let child = with(player(mode::SERVE), &[(fake_child::AGE_ENV, "100")]);
    let host = started(vec![child]);
    let handler = host.handler("player").unwrap();
    let first = pid_of(&handler);
    let generations = handler.generations();
    let sit = command("player", "/test.seat.v1.SitDown");
    for connection in 2..=4 {
        let connected = fake_child::eventually(Duration::from_secs(20), || {
            let _ = handler.handle(&sit, Deadline::NONE).awaited();
            *generations.borrow() >= connection
        });
        assert!(connected, "connection {connection}");
    }
    let answered = fake_child::eventually(Duration::from_secs(20), || {
        let answered = handler.handle(&sit, Deadline::NONE).awaited();
        answered.is_ok_and(|answered| answered.program_version == first)
    });
    assert!(answered, "the same child goes on");
    host.shutdown_blocking();
}

/// A child whose health reports NOT_SERVING past its grace is restarted,
/// its grace from when its watch first said so (C-0765).
#[test]
fn a_child_not_serving_past_its_grace_is_restarted() {
    use crate::vitals::Verdict;
    use fake_child::CONTROL_ENV;
    let socket = scratch("nsctl.sock");
    let control = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let supervised = OnTheClock::start(
        with(
            player(mode::SERVE),
            &[(CONTROL_ENV, socket.to_str().unwrap())],
        ),
        3,
    );
    let (mut fake, _) = control.accept().unwrap();
    let first = pid_of(&supervised.handler());
    std::io::Write::write_all(&mut fake, b"0").unwrap();
    assert_eq!(supervised.verdict(), Verdict::Down, "its watch, at 0 ms");
    assert_eq!(supervised.check(true), Verdict::Down, "1000 ms");
    assert_eq!(supervised.check(true), Verdict::Restart, "2000 ms");
    supervised.restarted();
    supervised.came_up(2);
    let _ = crate::disk::remove_file(&socket);
    assert_ne!(pid_of(&supervised.handler()), first);
    assert!(!alive(&first));
    supervised.host.shutdown_blocking();
}

/// A child that answers its checks again within its grace is up again,
/// and not restarted however long it then stays healthy (C-0766).
#[test]
fn a_child_healthy_again_within_its_grace_is_not_restarted() {
    use crate::vitals::Verdict;
    let wedge = scratch("recover");
    let supervised = OnTheClock::start(
        with(
            player(mode::SERVE),
            &[(fake_child::CHECK_HANG_ENV, wedge.to_str().unwrap())],
        ),
        3,
    );
    crate::disk::write(&wedge, "").unwrap();
    let pid = pid_of(&supervised.handler());
    assert_eq!(supervised.check(false), Verdict::Down, "1100 ms");
    crate::disk::remove_file(&wedge).unwrap();
    for _ in 0..3 {
        assert_eq!(supervised.check(true), Verdict::Up);
    }
    let answered = supervised.sit().expect("the child answers again");
    assert_eq!(answered.program_version, pid, "the same child");
    supervised.host.shutdown_blocking();
}

/// C-1202, decision 14.164 (`health.md` §8): a child whose failure
/// threshold is 3 and which answers one liveness check past its deadline,
/// then SERVING, is never withdrawn: below the threshold a failure
/// changes nothing, and the same child answers throughout.
#[test]
fn a_failed_liveness_check_below_the_failure_threshold_changes_nothing() {
    use crate::vitals::Verdict;
    let wedge = scratch("threshold");
    let supervised = OnTheClock::configured(
        with(
            player(mode::SERVE),
            &[(fake_child::CHECK_HANG_ENV, wedge.to_str().unwrap())],
        ),
        3,
        |config| {
            config.supervision.liveness_failure_threshold = std::num::NonZeroU32::new(3).unwrap();
        },
    );
    crate::disk::write(&wedge, "").unwrap();
    let pid = pid_of(&supervised.handler());
    assert_eq!(supervised.check(false), Verdict::Up, "one failure, 1100 ms");
    let answered = supervised.sit().expect("still sent its calls");
    assert_eq!(answered.program_version, pid, "the same child");
    crate::disk::remove_file(&wedge).unwrap();
    assert_eq!(supervised.check(true), Verdict::Up, "SERVING again");
    let answered = supervised.sit().expect("the child answers");
    assert_eq!(answered.program_version, pid, "the same child");
    supervised.host.shutdown_blocking();
}

/// C-1205, decision 14.164 (`health.md` §8): each restart for liveness
/// waits on the restart backoff, on the host's clock, the second longer
/// than the first (1 s, then 1.6 s by default), so a child that keeps
/// failing is not relaunched in a hot loop.
#[test]
fn each_restart_for_liveness_waits_longer_than_the_one_before() {
    let delays = restart_delays("backoff", 0.5);
    assert!(delays[1] > delays[0], "{delays:?}");
    assert_eq!(
        delays,
        [Duration::from_millis(1_000), Duration::from_millis(1_600)]
    );
}

/// C-1205: the restart backoff's jitter is drawn from the randomness the
/// host gives its launcher (its time, [`Host::launcher`]), not one only a
/// test can replace, and moves each delay either side of the backoff's by
/// up to a fifth by default: the host's fixed draw gives exact delays, the
/// least at 0, the most near 1.
#[test]
fn the_restart_backoff_is_jittered_either_side_by_the_hosts_draw() {
    assert_eq!(
        restart_delays("least", 0.0),
        [Duration::from_millis(800), Duration::from_millis(1_280)]
    );
    assert_eq!(
        restart_delays("most", 1.0),
        [Duration::from_millis(1_200), Duration::from_millis(1_920)]
    );
}

/// The delays before the first two restarts for liveness of a child that
/// keeps failing, under the default backoff, its jitter drawn `draw` by
/// the host; the wedge file named `wedge`.
fn restart_delays(wedge: &str, draw: f64) -> Vec<Duration> {
    use crate::vitals::Verdict;
    let wedge = scratch(wedge);
    let supervised = OnTheClock::drawing(
        with(
            player(mode::SERVE),
            &[(fake_child::CHECK_HANG_ENV, wedge.to_str().unwrap())],
        ),
        3,
        |config| {
            let defaults = crate::config::Supervision::default();
            config.supervision.initial_backoff_ms = defaults.initial_backoff_ms;
            config.supervision.max_backoff_ms = defaults.max_backoff_ms;
        },
        Hooks::default(),
        draw,
    );
    let mut delays = Vec::new();
    for child in 1..=2 {
        crate::disk::write(&wedge, "").unwrap();
        assert_eq!(supervised.check(false), Verdict::Down, "child {child}");
        assert_eq!(supervised.check(false), Verdict::Down, "child {child}");
        assert_eq!(supervised.check(false), Verdict::Restart, "child {child}");
        // Unwedged for the new child's readying check.
        crate::disk::remove_file(&wedge).unwrap();
        delays.push(supervised.restarted());
        supervised.came_up(child + 1);
    }
    supervised.host.shutdown_blocking();
    delays
}

/// A component restarted for its health as often as its limit stays down
/// the next time: its child stopped and none launched, its calls failing
/// retryably as a child not running does, until the host ends (C-0767). It waits for a
/// person from there on, so it is told him once, with its component and why
/// (BUS-AWAY-001), and each end and each launch before it is on record.
#[test]
fn past_its_restart_limit_a_child_stays_down() {
    use crate::vitals::Verdict;
    let wedge = scratch("limit");
    let supervised = OnTheClock::start(
        with(
            player(mode::SERVE),
            &[(fake_child::CHECK_HANG_ENV, wedge.to_str().unwrap())],
        ),
        1,
    );
    crate::disk::write(&wedge, "").unwrap();
    let first = pid_of(&supervised.handler());
    assert_eq!(supervised.check(false), Verdict::Down);
    assert_eq!(supervised.check(false), Verdict::Down);
    assert_eq!(supervised.check(false), Verdict::Restart);
    // Unwedged for the new child's readying check, wedged once it is up.
    crate::disk::remove_file(&wedge).unwrap();
    supervised.restarted();
    supervised.came_up(2);
    crate::disk::write(&wedge, "").unwrap();
    let second = pid_of(&supervised.handler());
    assert_ne!(second, first);
    assert_eq!(supervised.check(false), Verdict::Down);
    assert_eq!(supervised.check(false), Verdict::Down);
    assert_eq!(supervised.check(false), Verdict::GiveUp);
    assert!(
        supervised.no_sockets(),
        "the given-up child's socket is gone"
    );
    let down = supervised.sit().expect_err("given up");
    assert!(is_retryable(&down), "{down:?}");
    assert_eq!(cause(&down), Some(crate::remote::causes::NOT_RUNNING));
    crate::disk::remove_file(&wedge).unwrap();
    assert!(!alive(&first) && !alive(&second));
    let seen = supervised.seen();
    assert_eq!(
        supervised.host.shutdown_blocking(),
        [("player".to_string(), ChildExit::NotRunning)]
    );
    assert_eq!(seen.losses(), ["unhealthy", "unhealthy", "given_up"]);
    let line = |level: &str, reason: Option<&str>| (level.into(), reason.map(str::to_string));
    let expected = [
        line("INFO", None),
        line("INFO", Some("unhealthy")),
        line("INFO", None),
        line("INFO", Some("unhealthy")),
        line("ERROR", Some("unhealthy")),
    ];
    assert_eq!(seen.lines(), expected);
}

/// Why (C-2501, MANAGE-MEASURE-005): a crash that a new launch hides is seen nowhere but
/// here: its component answers again before anybody asks. It is a loss of its own, on
/// record beside the launch after it, and nobody is woken for it.
#[test]
fn a_child_that_crashes_is_a_loss_and_on_record_with_the_launch_after_it() {
    let supervised = OnTheClock::start(player(mode::SERVE), 3);
    let dies = command("player", "/test.seat.v1.Die");
    let died = supervised.handler().handle(&dies, Deadline::NONE).awaited();
    died.expect_err("the child died mid-call");
    supervised.came_up(2);
    let seen = supervised.seen();
    assert_eq!(seen.losses(), ["exited"]);
    let line = |reason: Option<&str>| ("INFO".to_string(), reason.map(str::to_string));
    let expected = [line(None), line(Some("exited")), line(None)];
    assert_eq!(seen.lines(), expected);
    supervised.host.shutdown_blocking();
    assert_eq!(seen.losses(), ["exited"], "a stop asked for is no loss");
}

/// C-1201, decision 14.164 (child-protocol.md §8): readiness withdraws,
/// liveness restarts. A child whose readiness reports NOT_SERVING, its
/// liveness SERVING, is sent no call for as long as that lasts, past its
/// grace included, and is never restarted for it: a dependency it waits
/// for is not mended by a restart. Ready again, the same child answers.
#[test]
fn a_child_not_ready_is_sent_no_call_and_never_restarted_for_it() {
    use crate::vitals::Verdict;
    use fake_child::CONTROL_ENV;
    let socket = scratch("unready.sock");
    let control = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let supervised = OnTheClock::start(
        with(
            player(mode::SERVE),
            &[(CONTROL_ENV, socket.to_str().unwrap())],
        ),
        3,
    );
    let (mut fake, _) = control.accept().unwrap();
    let first = pid_of(&supervised.handler());
    assert!(supervised.applied(), "published as it came up");
    std::io::Write::write_all(&mut fake, b"r").unwrap();
    assert!(!supervised.applied(), "withdrawn: not ready");
    for _ in 0..4 {
        assert_eq!(supervised.check(true), Verdict::Up, "live throughout");
    }
    let down = supervised.sit().expect_err("not sent");
    assert!(is_retryable(&down), "{down:?}");
    assert_eq!(cause(&down), Some(crate::remote::causes::NOT_SERVING));
    std::io::Write::write_all(&mut fake, b"R").unwrap();
    assert!(supervised.applied(), "published again: ready");
    let answered = supervised.sit().expect("the child answers again");
    assert_eq!(answered.program_version, first, "the same child");
    let _ = crate::disk::remove_file(&socket);
    let seen = supervised.seen();
    supervised.host.shutdown_blocking();
    assert_eq!(seen.losses(), [""; 0], "it was there throughout");
}

/// C-1204, decision 14.164 (child-protocol.md §8): a running child whose
/// health answers its liveness NOT_FOUND breaks the protocol, and is
/// misconfigured, not unhealthy: reported
/// `EMBEDDED_REASON_CHILD_NOT_SERVING` (its status the code's name),
/// stopped, and none launched, its calls failing retryably as past the
/// restart limit. A restart would only launch the same misconfiguration.
#[test]
fn a_child_whose_health_does_not_serve_the_named_statuses_is_stopped_and_not_restarted() {
    use fake_child::CONTROL_ENV;
    let socket = scratch("unserved.sock");
    let control = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let supervised = OnTheClock::start(
        with(
            player(mode::SERVE),
            &[(CONTROL_ENV, socket.to_str().unwrap())],
        ),
        3,
    );
    let (mut fake, _) = control.accept().unwrap();
    let first = pid_of(&supervised.handler());
    assert!(supervised.applied(), "published as it came up");
    std::io::Write::write_all(&mut fake, b"n").unwrap();
    // The child applies the byte on its own time; its liveness watch
    // ends only once it has, and the supervisor withdraws it then. Only
    // after that may the interval pass: a check run before the child
    // applied it would find it SERVING, and the clock moves no further.
    assert!(!supervised.applied(), "withdrawn: its liveness unserved");
    supervised.clock.advance(INTERVAL);
    let refused = supervised
        .misconfigured
        .recv_timeout(Duration::from_secs(20))
        .expect("the supervisor stopped its misconfigured child");
    assert!(
        matches!(
            &refused,
            HostError::NotServing { component, status, .. }
                if component == "player" && status == "NOT_FOUND"
        ),
        "{refused:?}"
    );
    assert_eq!(
        coded_diagnostic::Diagnostic::code(&refused),
        "EMBEDDED_REASON_CHILD_NOT_SERVING"
    );
    assert!(!alive(&first), "stopped");
    assert!(supervised.no_sockets(), "and none launched");
    let down = supervised.sit().expect_err("given up");
    assert!(is_retryable(&down), "{down:?}");
    assert_eq!(cause(&down), Some(crate::remote::causes::NOT_RUNNING));
    let seen = supervised.seen();
    assert_eq!(
        supervised.host.shutdown_blocking(),
        [("player".to_string(), ChildExit::NotRunning)]
    );
    assert_eq!(seen.losses(), ["refused", "given_up"]);
    let alerts = seen.lines().into_iter();
    let alerts: Vec<_> = alerts.filter(|(level, _)| level == "ERROR").collect();
    let reason = Some("EMBEDDED_REASON_CHILD_NOT_SERVING".to_string());
    assert_eq!(alerts, [("ERROR".to_string(), reason)], "told once");
}

/// C-1203, decision 14.164 (health.md section 2, child-protocol.md
/// section 8): a supervisor ignores a child's liveness during a stop it
/// started. A server takes its liveness down as it stops; read as a
/// failure, that would restart the very child the host is stopping. The
/// stop begins (the child's stdin ends), then the child's liveness reports
/// NOT_SERVING before it exits, which a supervisor still watching it
/// judges at once (C-0765): nothing is judged, and supervision ends with
/// that child's own exit, none launched.
#[test]
fn a_child_the_host_is_stopping_is_not_restarted_for_its_liveness() {
    use fake_child::CONTROL_ENV;
    let socket = scratch("stopping.sock");
    let control = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let player = with(
        player(mode::STOPPING),
        &[(CONTROL_ENV, socket.to_str().unwrap())],
    );
    let OnTheClock {
        host,
        judged,
        sockets,
        ..
    } = OnTheClock::configured(player, 3, |config| {
        // The child exits when the test says, long before this.
        config.supervision.shutdown_grace_ms = 600_000;
    });
    let (mut fake, _) = control.accept().unwrap();
    fake.set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let stopping = std::thread::spawn(move || host.shutdown_blocking());
    let mut told = [0u8];
    std::io::Read::read_exact(&mut fake, &mut told).expect("the stop began");
    assert_eq!(told, [fake_child::STOPPING], "its liveness NOT_SERVING");
    std::io::Write::write_all(&mut fake, &[fake_child::EXIT]).unwrap();
    assert_eq!(
        stopping.join().expect("the stop ends"),
        [("player".to_string(), ChildExit::Exited(Some(0)))],
        "supervision ended with the child it stopped"
    );
    let _ = crate::disk::remove_file(&socket);
    assert_eq!(judged.try_iter().collect::<Vec<_>>(), [], "nothing judged");
    assert_eq!(files_in(&sockets), 0, "none launched");
}

/// C-1203, decision 14.164 (child-protocol.md section 8): a stop the host
/// starts is heeded before any launch. The supervisor has just stopped its
/// child for its liveness and is about to launch another when the host
/// starts its stop: no child is launched, and supervision ends.
#[test]
fn a_stop_started_as_a_child_is_restarted_launches_no_other() {
    use crate::vitals::Verdict;
    use fake_child::CONTROL_ENV;
    let socket = scratch("relaunch.sock");
    let control = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let hold = Arc::new(tokio::sync::Notify::new());
    let (launch, launched) = mpsc::channel();
    let hooks = Hooks {
        relaunching: Some(Arc::clone(&hold)),
        launched: Some(launch),
        ..Hooks::default()
    };
    let player = with(
        player(mode::SERVE),
        &[(CONTROL_ENV, socket.to_str().unwrap())],
    );
    let supervised = OnTheClock::hooked(player, 3, |_| {}, hooks);
    let (mut fake, _) = control.accept().unwrap();
    assert_eq!(launched.try_iter().count(), 1, "the first child");
    std::io::Write::write_all(&mut fake, b"0").unwrap();
    assert_eq!(supervised.verdict(), Verdict::Down, "its watch, at 0 ms");
    assert_eq!(supervised.check(true), Verdict::Down, "1000 ms");
    assert_eq!(supervised.check(true), Verdict::Restart, "2000 ms");
    supervised.host.signal_all();
    hold.notify_one();
    assert_eq!(
        supervised.host.shutdown_blocking(),
        [("player".to_string(), ChildExit::NotRunning)]
    );
    let _ = crate::disk::remove_file(&socket);
    assert_eq!(launched.try_iter().count(), 0, "none launched");
}

/// A child healthy for the whole reset window, unbroken, clears its
/// component's restart count: wedged again past its grace, it is restarted
/// once more, not given up (C-0769; decision 14.67). The supervisor's clock
/// is the test's.
#[test]
fn a_child_healthy_for_the_reset_window_clears_the_restart_count() {
    use crate::vitals::Verdict;
    let wedge = scratch("reset");
    let supervised = OnTheClock::resetting(
        with(
            player(mode::SERVE),
            &[(fake_child::CHECK_HANG_ENV, wedge.to_str().unwrap())],
        ),
        1,
        INTERVAL * 3,
    );
    crate::disk::write(&wedge, "").unwrap();
    assert_eq!(supervised.check(false), Verdict::Down);
    assert_eq!(supervised.check(false), Verdict::Down);
    assert_eq!(supervised.check(false), Verdict::Restart);
    crate::disk::remove_file(&wedge).unwrap();
    supervised.restarted();
    supervised.came_up(2);
    for _ in 0..4 {
        assert_eq!(supervised.check(true), Verdict::Up);
    }
    crate::disk::write(&wedge, "").unwrap();
    assert_eq!(supervised.check(false), Verdict::Down);
    assert_eq!(supervised.check(false), Verdict::Down);
    assert_eq!(supervised.check(false), Verdict::Restart);
    crate::disk::remove_file(&wedge).unwrap();
    drop(supervised.host.shutdown_blocking());
}

/// A command in flight on a child that is restarted fails retryably, and
/// is never sent again: not to the new child, nor to the old one twice
/// (C-0768). The fake says on its control socket when the command has
/// reached it.
#[test]
fn a_command_in_flight_on_a_restarted_child_fails_retryably_once() {
    use crate::vitals::Verdict;
    use fake_child::{CONTROL_ENV, LOG_ENV};
    let socket = scratch("ifctl.sock");
    let log = scratch("inflight.log");
    let wedge = scratch("inflight");
    let control = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let supervised = OnTheClock::start(
        with(
            player(mode::SERVE),
            &[
                (CONTROL_ENV, socket.to_str().unwrap()),
                (LOG_ENV, log.to_str().unwrap()),
                (fake_child::CHECK_HANG_ENV, wedge.to_str().unwrap()),
            ],
        ),
        3,
    );
    let (mut fake, _) = control.accept().unwrap();
    let first = pid_of(&supervised.handler());
    let handler = supervised.handler();
    let in_flight = std::thread::spawn(move || {
        handler
            .handle(&command("player", "/test.seat.v1.Hang"), Deadline::NONE)
            .awaited()
    });
    fake.set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let mut reached = [0u8];
    std::io::Read::read_exact(&mut fake, &mut reached).unwrap();
    assert_eq!(reached[0], fake_child::HUNG, "the command is in flight");
    crate::disk::write(&wedge, "").unwrap();
    assert_eq!(supervised.check(false), Verdict::Down);
    assert_eq!(supervised.check(false), Verdict::Down);
    assert_eq!(supervised.check(false), Verdict::Restart);
    let failed = in_flight
        .join()
        .unwrap()
        .expect_err("its child was stopped");
    assert!(is_retryable(&failed), "{failed:?}");
    crate::disk::remove_file(&wedge).unwrap();
    supervised.restarted();
    supervised.came_up(2);
    let second = pid_of(&supervised.handler());
    assert!(supervised.sit().is_ok());
    let _ = crate::disk::remove_file(&socket);
    let logged = crate::disk::read_to_string(&log).unwrap();
    let hung: Vec<&str> = logged.lines().filter(|l| l.contains("Hang")).collect();
    assert_eq!(
        hung,
        [format!("handle /test.seat.v1.Hang {first}")],
        "sent once, to the first child: {logged}"
    );
    assert!(logged.contains(&format!("handle /test.seat.v1.SitDown {second}")));
    supervised.host.shutdown_blocking();
}

// ---------------------------------------------------------------------
// Readiness: health SERVING on the host's path within the start limit
// (the child protocol's section 2; decision 14.80; C-0869 and C-0870).
// The start limit runs on the supervisor's clock, which the test moves a
// check interval at a time: never a wait.

/// The start limit the scenarios' fixture gives.
const START_LIMIT_MS: u64 = 5_000;

/// `player` started on a clock the test moves, its start limit
/// [`START_LIMIT_MS`] and its check interval [`INTERVAL`], in a socket
/// directory of its own: the start's answer, once the test has moved the
/// clock on `checks` check intervals (a start that answers before is
/// answered at once).
fn start_on_the_clock(player: Entry, checks: u64) -> (Result<Host, HostError>, TestDir) {
    start_seeing(player, checks, None)
}

/// [`start_on_the_clock`], the clock moved on only once a check of the
/// starting child has answered `first` (when given): forced, never raced.
fn start_seeing(
    player: Entry,
    checks: u64,
    first: Option<ServingStatus>,
) -> (Result<Host, HostError>, TestDir) {
    let sockets = for_sockets("angzarr-start");
    let mut config = config(vec![player]);
    let dir = sockets.to_path_buf();
    config.supervision.handshake_timeout_ms = START_LIMIT_MS.try_into().unwrap();
    config.supervision.health_check_interval_ms = millis(INTERVAL);
    config.supervision.health_check_deadline_ms = millis(DEADLINE);
    let clock = crate::clock::ManualClock::new();
    let (saw, seen) = mpsc::channel();
    let hooks = Hooks {
        clock: Some(clock.clone()),
        starting: Some(saw),
        ..Hooks::default()
    };
    let (answer, answered) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = answer.send(Host::start_with(config, &dir, hooks));
    });
    if let Some(first) = first {
        assert_eq!(seen.recv_timeout(Duration::from_secs(20)), Ok(first));
    }
    for _ in 0..checks {
        if let Ok(started) = answered.try_recv() {
            return (started, sockets);
        }
        clock.advance(INTERVAL);
    }
    let started = answered
        .recv_timeout(Duration::from_secs(20))
        .expect("start answers");
    (started, sockets)
}

/// Why: a library waits only on its host's time. A child that has started and
/// is not ready is looked at again once `start_poll_ms` has passed, here an
/// hour of the host's, which the test lets pass; on tokio's timer it would be
/// a real one. Nothing else of the start's comes due before.
#[test]
fn a_starting_child_is_looked_at_again_on_the_hosts_time() {
    const HOUR: Duration = Duration::from_secs(3_600);
    const NEVER_MS: u64 = 1 << 60;
    let sockets = for_sockets("angzarr-start-poll");
    let child = with(
        player(mode::SERVE),
        &[(fake_child::HEALTH_ENV, fake_child::health::NOT_SERVING)],
    );
    let mut config = config(vec![child]);
    config.supervision.start_poll_ms = millis(HOUR);
    config.supervision.handshake_timeout_ms = NEVER_MS.try_into().unwrap();
    config.supervision.health_check_interval_ms = NEVER_MS.try_into().unwrap();
    config.supervision.health_check_deadline_ms = NEVER_MS.try_into().unwrap();
    let clock = crate::clock::ManualClock::new();
    let (saw, looked) = mpsc::channel();
    let hooks = Hooks {
        clock: Some(clock.clone()),
        starting: Some(saw),
        ..Hooks::default()
    };
    let dir = sockets.to_path_buf();
    let starting = std::thread::spawn(move || Host::start_with(config, &dir, hooks));
    let (began, mut looks) = (Instant::now(), 0);
    while looks < 3 {
        assert!(began.elapsed() < Duration::from_secs(20), "{looks} looks");
        clock.advance(HOUR);
        looks += looked
            .recv_timeout(Duration::from_millis(10))
            .iter()
            .count();
    }
    clock.advance(Duration::from_millis(NEVER_MS));
    let refused = starting.join().unwrap().err();
    assert!(
        matches!(refused, Some(HostError::NotServing { .. })),
        "{refused:?}"
    );
}

/// A starting child's health that tells its connections apart: the first `hung` of them
/// answer no check, as one whose other end is gone does not; on the next, the checks
/// answer NOT_SERVING twice and then SERVING.
#[derive(Clone)]
struct Starting {
    /// Which connection this is, from 1.
    connection: usize,
    hung: usize,
    checks: Arc<AtomicU64>,
}

#[tonic::async_trait]
impl tonic_health::pb::health_server::Health for Starting {
    type WatchStream =
        tokio_stream::wrappers::ReceiverStream<Result<HealthCheckResponse, tonic::Status>>;

    async fn check(
        &self,
        _: tonic::Request<HealthCheckRequest>,
    ) -> Result<tonic::Response<HealthCheckResponse>, tonic::Status> {
        if self.connection <= self.hung {
            return std::future::pending().await;
        }
        let status = match self.checks.fetch_add(1, Ordering::SeqCst) {
            0 | 1 => ServingStatus::NotServing,
            _ => ServingStatus::Serving,
        };
        let status = status as i32;
        Ok(tonic::Response::new(HealthCheckResponse { status }))
    }

    async fn watch(
        &self,
        _: tonic::Request<HealthCheckRequest>,
    ) -> Result<tonic::Response<Self::WatchStream>, tonic::Status> {
        Err(tonic::Status::unimplemented("no health watch"))
    }
}

/// How many connections a child's start made until it was ready, its first `hung` of them
/// answering nothing. The child's process only lives; its socket is served here.
async fn connections_until_ready(hung: usize) -> usize {
    use tonic_health::pb::health_server::HealthServer;
    let sockets = for_sockets("angzarr-ready");
    let socket = sockets.join("child.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let made = Arc::new(AtomicU64::new(0));
    let (counted, checks) = (Arc::clone(&made), Arc::new(AtomicU64::new(0)));
    tokio::spawn(async move {
        loop {
            let (io, _) = listener.accept().await.unwrap();
            let connection = counted.fetch_add(1, Ordering::SeqCst) as usize + 1;
            let checks = Arc::clone(&checks);
            let health = HealthServer::new(Starting {
                connection,
                hung,
                checks,
            });
            let one = tokio_stream::once(Ok::<_, std::io::Error>(io));
            // The stream stays open: a server whose incoming ended would stop.
            let incoming = tokio_stream::StreamExt::chain(one, tokio_stream::pending());
            let server = tonic::transport::Server::builder().add_service(health);
            tokio::spawn(server.serve_with_incoming(incoming));
        }
    });
    let mut child = Command::new("sleep")
        .arg("600")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut supervision = config(Vec::new()).supervision;
    supervision.start_poll_ms = millis(Duration::from_millis(1));
    supervision.health_check_deadline_ms = millis(Duration::from_millis(500));
    supervision.handshake_timeout_ms = millis(Duration::from_secs(20));
    let clock = Clock::of(Arc::new(crate::TokioTime::new()));
    let spawn: Arc<dyn Spawn> = Arc::new(TokioSpawn::new(tokio::runtime::Handle::current()));
    let given = (&clock, &unobserved(), &spawn);
    let ready = ready("player", &mut child, &socket, &supervision, given, false).await;
    let (_connection, status) = ready.expect("it came to serve");
    assert_eq!(status, ServingStatus::Serving);
    made.load(Ordering::SeqCst) as usize
}

/// Why: a child may take minutes to start, and is asked every `start_poll_ms`. Each answer
/// says that its connection is good: one dropped at every look would be hundreds made, for
/// nothing, to a process that is busy starting.
#[tokio::test]
async fn a_starting_child_that_answers_is_asked_on_the_same_connection() {
    assert_eq!(connections_until_ready(0).await, 1);
}

/// Why: a connection made as the child came up may never answer. Asked on it again and
/// again, a child that has long come to serve would fail its start.
#[tokio::test]
async fn a_starting_childs_connection_that_answers_nothing_is_replaced() {
    assert_eq!(connections_until_ready(1).await, 2);
}

/// A component that never says what it is.
struct Undescribed;

#[tonic::async_trait]
impl angzarr_proto_component::v1::component_service_server::ComponentService for Undescribed {
    async fn describe(
        &self,
        _: tonic::Request<angzarr_proto_component::v1::DescribeRequest>,
    ) -> Result<tonic::Response<pb::ComponentDescriptor>, tonic::Status> {
        std::future::pending().await
    }
}

/// Why: a library waits only on its host's time. A child that does not answer
/// `Describe` is given up on once the call timeout, here an hour, has passed
/// on the host's time.
#[tokio::test(flavor = "multi_thread")]
async fn a_describe_is_given_up_on_the_hosts_time() {
    use angzarr_proto_component::v1::component_service_server::ComponentServiceServer;
    const HOUR: Duration = Duration::from_secs(3_600);
    let served = tonic::service::Routes::new(ComponentServiceServer::new(Undescribed));
    let link = crate::remote::tests::child(served).await;
    let channel = link.channel.read().unwrap().clone().expect("connected");
    let sockets = for_sockets("angzarr-describe");
    let clock = crate::clock::ManualClock::new();
    let mut supervisor = fake_supervisor(&sockets);
    supervisor.sidecar = true;
    supervisor.supervision.call_timeout_ms = millis(HOUR);
    supervisor.time = clock.clone();
    let passes = tokio::task::spawn_blocking(move || clock.advance(HOUR));
    let asking = supervisor.describe_sidecar(&channel);
    let given_up = tokio::time::timeout(Duration::from_secs(30), asking).await;
    assert!(given_up.is_ok(), "held on tokio's time");
    assert!(supervisor.undescribed());
    passes.await.unwrap();
}

/// The check intervals the start limit holds: the clock moved on by each,
/// the limit has passed.
const START_CHECKS: u64 = START_LIMIT_MS / INTERVAL.as_millis() as u64;

/// C-0869, both rows: a child not SERVING on the host's path within the
/// start limit fails its start, `EMBEDDED_REASON_CHILD_NOT_SERVING` naming
/// the component, the last status it reported (`NOT_SERVING`, or `none` for
/// a child that never listens) and the limit; the child is stopped and
/// the socket file at the path the host chose removed.
#[test]
fn a_child_not_serving_within_the_start_limit_fails_its_start() {
    use coded_diagnostic::Diagnostic;
    use fake_child::{health, HEALTH_ENV};
    let tag = format!("not-serving-{}", std::process::id());
    let rows = [
        (
            with(player(mode::SERVE), &[(HEALTH_ENV, health::NOT_SERVING)]),
            "NOT_SERVING",
            Some(ServingStatus::NotServing),
        ),
        (player(mode::SILENT), "none", None),
    ];
    for (child, status, first) in rows {
        let child = with(child, &[(TAG_ENV, &tag)]);
        let (started, sockets) = start_seeing(child, START_CHECKS, first);
        let refused = started.err().expect("the start fails");
        assert_eq!(
            refused,
            HostError::NotServing {
                component: "player".to_string(),
                status: status.to_string(),
                timeout_ms: START_LIMIT_MS,
                exited: Some(Report::of(&HostError::NeverReady {
                    component: "player".to_string(),
                    status: status.to_string(),
                })),
            }
        );
        assert_eq!(refused.code(), "EMBEDDED_REASON_CHILD_NOT_SERVING");
        let told = format!("{refused:?}");
        assert!(told.contains("ANGZARR_SOCKET"), "what to look at: {told}");
        assert_eq!(running_with_tag(&tag), 0, "the child is stopped: {status}");
        assert_eq!(
            files_in(&sockets),
            0,
            "the socket file is removed: {status}"
        );
    }
}

/// C-1126: a child that describes itself as what no launched component
/// is cannot be registered (decision 14.157): its start
/// fails under `ANGZARR_REASON_DESCRIPTOR_NO_KIND`, naming the component
/// alone, and the child is stopped and its socket file removed.
#[test]
fn a_child_describing_a_kind_that_is_not_launched_fails_its_start() {
    use coded_diagnostic::Diagnostic;
    use fake_child::{kind, KIND_ENV};
    let tag = format!("another-kind-{}", std::process::id());
    let child = with(
        player(mode::SERVE),
        &[(KIND_ENV, kind::INGESTER), (TAG_ENV, &tag)],
    );
    let (started, sockets) = start_on_the_clock(child, 0);
    let refused = started.err().expect("the start fails");
    assert_eq!(refused.code(), "ANGZARR_REASON_DESCRIPTOR_NO_KIND");
    let args: Vec<(&str, String)> = (refused.args().into_iter())
        .map(|(name, arg)| (name, format!("{arg:?}")))
        .collect();
    assert_eq!(
        args,
        [(
            "component",
            format!("{:?}", coded_diagnostic::Arg::from("player"))
        )]
    );
    assert_eq!(running_with_tag(&tag), 0, "the child is stopped");
    assert_eq!(files_in(&sockets), 0, "the socket file is removed");
}

/// child-protocol.md §7 (review r4 F5): a child refused at its start (here
/// described as an ingester) is then stopped as §5 stops
/// a child, its stdin closed first, so a child that exits on its stdin's
/// end does: never killed outright, it is let finish its calls and remove
/// its own socket.
#[test]
fn a_child_refused_at_its_start_is_stopped_by_its_stdins_end() {
    use fake_child::{kind, EOF_MARK_ENV, KIND_ENV};
    let mark = TestFile::new("angzarr-host-refused", "eof");
    let child = with(
        player(mode::SERVE),
        &[
            (KIND_ENV, kind::INGESTER),
            (EOF_MARK_ENV, mark.to_str().unwrap()),
        ],
    );
    let (started, _sockets) = start_on_the_clock(child, 0);
    assert!(started.is_err(), "the start fails");
    assert_eq!(
        crate::disk::read_to_string(&*mark).map_or(0, |text| text.lines().count()),
        1,
        "the child exited on its stdin's end"
    );
}

/// C-1128: a restarted child is held to the first child's description,
/// the host taking its component's shape only when it starts (decision
/// 14.157): one describing another component of its kind (here aggregate
/// `invoice`) is refused under `ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT`,
/// naming the component and its kind, and stopped; the component stays
/// registered as its first child described it. The refusal is told to the
/// host's observer, and the next launch waits the restart backoff on the
/// host's time (told to the observer too), and counted on the host's
/// metrics (`angzarr.relaunch_failed`, `health.md` §8) before the observer
/// is told. Launched once more it is refused again: a wrong release counts one
/// launch each time, and one loss of the component's logic in all, or an
/// operator would read a component that keeps going away.
// @spec MANAGE-MEASURE-005
#[test]
fn a_restarted_child_describing_another_component_is_refused() {
    use crate::vitals::Verdict;
    use coded_diagnostic::Diagnostic;
    use fake_child::{CONTROL_ENV, EOF_MARK_ENV, RENAMED_ENV};
    let tag = format!("renamed-{}", std::process::id());
    let renamed = scratch("renamed");
    let mark = scratch("rneof");
    let socket = scratch("rnctl.sock");
    let control = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let child = with(
        player(mode::SERVE),
        &[
            (CONTROL_ENV, socket.to_str().unwrap()),
            (RENAMED_ENV, renamed.to_str().unwrap()),
            (EOF_MARK_ENV, mark.to_str().unwrap()),
            (TAG_ENV, &tag),
        ],
    );
    let supervised = OnTheClock::configured(child, 3, |config| {
        config.supervision.initial_backoff_ms = AN_HOUR;
        config.supervision.max_backoff_ms = AN_HOUR;
    });
    let (mut fake, _) = control.accept().unwrap();
    let first = supervised.handler().descriptor();
    crate::disk::write(&renamed, "invoice").unwrap();
    std::io::Write::write_all(&mut fake, b"0").unwrap();
    assert_eq!(supervised.verdict(), Verdict::Down, "its watch, at 0 ms");
    assert_eq!(supervised.check(true), Verdict::Down, "1000 ms");
    assert_eq!(supervised.check(true), Verdict::Restart, "2000 ms");
    supervised.restarted();
    let refused = (supervised.relaunch_failed)
        .recv_timeout(Duration::from_secs(20))
        .expect("the new child is refused");
    // The next launch waits the restart backoff on the host's time, told
    // to its observer, never on a timer of the supervisor's own.
    let delay = (supervised.delays)
        .recv_timeout(Duration::from_secs(20))
        .expect("the relaunch waits the restart backoff");
    assert_eq!(delay, Duration::from_millis(AN_HOUR.get()));
    assert_eq!(
        refused.code(),
        "ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT"
    );
    assert_eq!(
        (supervised.metrics)
            .relaunch_failures("player", "ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT"),
        1,
        "counted once: {:?}",
        supervised.metrics.measures()
    );
    let args: Vec<(&str, String)> = (refused.args().into_iter())
        .map(|(name, arg)| (name, format!("{arg:?}")))
        .collect();
    let text = |value: &str| format!("{:?}", coded_diagnostic::Arg::from(value));
    assert_eq!(
        args,
        [
            ("component", text("player")),
            ("component_kind", text("COMPONENT_KIND_AGGREGATE")),
            ("described_component", text("invoice")),
        ]
    );
    assert_eq!(running_with_tag(&tag), 0, "the new child is stopped");
    // Stopped as §5 stops a child (review r4 F5): the first for its
    // health, then the refused one, each by its stdin's end.
    assert_eq!(
        crate::disk::read_to_string(&mark).map_or(0, |text| text.lines().count()),
        2,
        "both children exited on their stdin's end"
    );
    assert_eq!(supervised.handler().descriptor(), first, "the first kept");
    supervised.clock.advance(delay);
    let again = (supervised.relaunch_failed)
        .recv_timeout(Duration::from_secs(20))
        .expect("the next child is refused too");
    assert_eq!(again.code(), refused.code());
    assert_eq!(
        (supervised.metrics).relaunch_failures("player", refused.code()),
        2
    );
    let seen = supervised.seen();
    assert_eq!(seen.losses(), ["unhealthy", "refused"]);
    let _ = crate::disk::remove_file(&socket);
    supervised.host.shutdown_blocking();
}

/// Why: a start that says nothing for half a minute looks like one that hangs, and whoever
/// waits does not know for whom. He is told once, after five seconds.
#[test]
fn a_child_that_takes_long_is_named_while_it_is_waited_for() {
    const SECOND: Duration = Duration::from_secs(1);
    const HOUR: Duration = Duration::from_secs(3_600);
    let sockets = for_sockets("angzarr-start-long");
    let mut config = config(vec![player(mode::SILENT)]);
    config.supervision.start_poll_ms = millis(SECOND);
    config.supervision.handshake_timeout_ms = millis(HOUR);
    let clock = crate::clock::ManualClock::new();
    let logged = angzarr_embedded::testing::Logged::new();
    let hooks = Hooks {
        clock: Some(clock.clone()),
        logged: Some(logged.clone()),
        ..Hooks::default()
    };
    let dir = sockets.to_path_buf();
    let starting = std::thread::spawn(move || Host::start_with(config, &dir, hooks));
    let waits = || {
        let lines = logged.of(angzarr_embedded::log::CHILD).into_iter();
        let waits = lines.filter(|line| line.field("waited_ms").is_some());
        waits.collect::<Vec<_>>()
    };
    let began = Instant::now();
    while waits().is_empty() {
        assert!(began.elapsed() < Duration::from_secs(20), "nobody is told");
        clock.advance(SECOND);
    }
    clock.advance(SECOND);
    clock.advance(HOUR);
    let refused = starting.join().unwrap().err();
    assert!(refused.is_some(), "it never serves");
    let waits = waits();
    assert_eq!(waits.len(), 1, "once");
    assert_eq!(waits[0].field("component"), Some("player"));
    let waited = waits[0].field("waited_ms").expect("how long");
    assert!(
        waited.parse::<u64>().expect("a number") >= 5_000,
        "{waited}"
    );
}

/// C-0870: a child that exits before it reports SERVING fails its start at
/// once, its status `none`, and leaves no socket file.
#[test]
fn a_child_exiting_before_it_serves_fails_its_start() {
    let (started, sockets) = start_on_the_clock(player(mode::EXITS), 0);
    assert_eq!(
        started.err(),
        Some(HostError::NotServing {
            component: "player".to_string(),
            status: "none".to_string(),
            timeout_ms: START_LIMIT_MS,
            exited: Some(Report::of(&HostError::ExitedEarly {
                component: "player".to_string(),
                status: "3".to_string(),
            })),
        })
    );
    assert_eq!(files_in(&sockets), 0);
}

/// child-protocol.md §2 (review r4 F4): readiness is a `Check` of the
/// child's overall server answering SERVING; a host MAY also watch (§8),
/// and a child need serve no `Watch`. One whose health answers `Check` and
/// refuses `Watch` comes up, its health then checked alone. The clock never
/// moves: it is ready at its first check.
#[test]
fn a_child_serving_check_but_no_watch_comes_up() {
    use fake_child::NO_WATCH_ENV;
    let child = with(player(mode::SERVE), &[(NO_WATCH_ENV, "1")]);
    let (started, _sockets) = start_on_the_clock(child, 0);
    let host = started.expect("the child came up");
    let answered = host
        .handler("player")
        .expect("its handler")
        .handle(&command("player", "/test.seat.v1.SitDown"), Deadline::NONE)
        .awaited();
    assert!(answered.is_ok(), "{answered:?}");
    host.shutdown_blocking();
}

/// Readiness waits for SERVING: a child NOT_SERVING when it starts, turned
/// SERVING within the start limit, comes up then, the same child.
#[test]
fn a_child_serving_within_the_start_limit_comes_up() {
    use fake_child::{health, CONTROL_ENV, HEALTH_ENV};
    let socket = scratch("rdyctl.sock");
    let control = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let child = with(
        player(mode::SERVE),
        &[
            (HEALTH_ENV, health::NOT_SERVING),
            (CONTROL_ENV, socket.to_str().unwrap()),
        ],
    );
    let accepting = std::thread::spawn(move || {
        let (mut fake, _) = control.accept().unwrap();
        std::io::Write::write_all(&mut fake, b"1").unwrap();
        fake
    });
    let (started, _sockets) = start_on_the_clock(child, 0);
    let _fake = accepting.join().unwrap();
    let host = started.expect("the child came up");
    assert!(host.handler("player").is_some());
    host.shutdown_blocking();
}

/// Why (silent-error audit F12): a child the host could not kill (an
/// orphan left holding its socket) was reported `Killed` and its kill's
/// failure dropped. It is still `Killed` (no new exit), and the failure is
/// logged at error under the child target, naming the component and the
/// kill's text.
#[tokio::test]
async fn a_kill_that_fails_is_logged() {
    let logged = angzarr_embedded::testing::Logged::new();
    let refused = std::io::Error::other("toy-kill-refused");
    let exit = logged
        .during(async { killed("player", Err(refused)) })
        .await;

    assert!(matches!(exit, ChildExit::Killed), "{exit:?}");
    let failed = logged.of(angzarr_embedded::log::CHILD);
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(failed[0].level.to_string(), "ERROR");
    assert_eq!(failed[0].field("component"), Some("player"));
    assert!(
        failed[0]
            .field("ext_err_txt")
            .is_some_and(|t| t.contains("toy-kill-refused")),
        "{failed:?}"
    );
}
