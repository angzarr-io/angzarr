//! The buy-in application over a SQLite file, its process killed at a named point and
//! started again on that file, with nobody sending anything after: what a crash cut
//! off comes by itself (BUS-RUN-005), and nothing twice.

use std::io::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use angzarr_build_buyin_app::Components;
use angzarr_build_buyin_app::default_buy_in::DefaultBuyIn;
use angzarr_build_buyin_app::default_buy_in_wallet_policy::DefaultBuyInWalletPolicy;
use angzarr_build_buyin_app::default_table::DefaultTable;
use angzarr_build_buyin_app::default_table_buy_in_policy::DefaultTableBuyInPolicy;
use angzarr_build_buyin_app::default_wallet::DefaultWallet;
use angzarr_build_buyin_app::default_wallet_buy_in_policy::DefaultWalletBuyInPolicy;
use angzarr_build_buyin_app::default_wallet_table_policy::DefaultWalletTablePolicy;
use angzarr_build_buyin_app::domain::{Deposit, JoinTable};
use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::angzarr_ports::faulty::{At, FaultyStore};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::EndStreamRequest;
use angzarr_embedded::angzarr_router::cpb::{self, ReactorService};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::{Deadline, page_event};
use angzarr_embedded::markup::DomainMessage;
use angzarr_embedded::v1::{
    CommandBook, ComponentDescriptor, Cover, DeleteStreamRequest, EventBook, EventPage,
    ProjectorDescriptor, ReactorDescriptor, Uuid, component_descriptor::Kind,
};
use angzarr_embedded::{
    CommandBookExt as _, DeadLetterStore as _, EventStore as _, PositionKey, PositionStore as _,
    Registry, StreamRef, pack, type_name,
};
use angzarr_embedded_host::{App, TokioTime};
use angzarr_store_sqlite::SqliteStore;

use crate::killing::{Program, Tasks, Told, ends_at, store, told};

const PROGRAM: &str = "killed::the_program";

/// The projector and the reactor of the wallet, which the application has beside the
/// policies of the buy-in, and the first of these.
const JOURNAL: &str = "journal";
const CLERK: &str = "clerk";
const STARTS_BUY_INS: &str = "policy-table-buyin";

/// What the journal handled, a line each, what the clerk did outside, and what it said
/// when it was asked whether it had.
const HANDLED: &str = "handled.log";
const ACTS: &str = "acts.log";
const VERDICTS: &str = "verdicts.log";

/// How many wallets have two events each to be handled when the program is stopped, and
/// how many have one when it is killed as it starts.
const STOPPED: u16 = 500;
const MANY: u16 = 20;

// ------------------------------------------------------------- the program

/// The projector: it writes down what it handled.
struct Journal(Arc<Told>);

/// The reactor: what it does is outside, in a file.
struct Clerk(Arc<Told>);

fn note(folder: &Path, log: &str, line: &str) {
    let log = std::fs::File::options()
        .create(true)
        .append(true)
        .open(folder.join(log));
    // In one write: two steps note at once.
    let line = format!("{line}\n");
    (log.expect("the log opens").write_all(line.as_bytes())).expect("noted");
}

/// Whether the wallet's two handlers answer nothing in a program that does `does`: what
/// it records waits for them until it ends.
fn never_answers(does: &str) -> bool {
    let waits = ["many events waiting", "both unanswered", "none answered"];
    waits.iter().any(|end| does.ends_with(end))
}

/// The one event of `book`: its stream's number, its place there and its type.
fn line(book: &EventBook) -> String {
    let root = book.cover.as_ref().and_then(|cover| cover.root.as_ref());
    let page = book.pages.first().expect("an event");
    let number = root.map_or(0, |root| u16::from_be_bytes([root.value[0], root.value[1]]));
    format!("{number} {} {}", page.plain_sequence(), bare(page))
}

fn bare(page: &EventPage) -> String {
    let full = page_event(page).map(|any| type_name(&any.type_url));
    let bare = full.and_then(|full| full.rsplit('.').next());
    bare.unwrap_or_default().to_string()
}

impl cpb::ProjectorService for Journal {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            match &*self.0.does {
                does if never_answers(does) => std::future::pending().await,
                "ends itself at what it handles" | "again, not mended" => std::process::abort(),
                _ => {}
            }
            let handled = line(&EventBook {
                cover: Some(request.cover.clone()),
                pages: vec![request.event.clone()],
            });
            note(&self.0.folder, HANDLED, &handled);
            Ok(cpb::ProjectResponse::default())
        })
    }
}

impl ReactorService for Clerk {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactorTrigger,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        let act = line(&request.trigger.clone().unwrap_or_default());
        note(&self.0.folder, ACTS, &act);
        Box::pin(std::future::ready(Ok(cpb::ReactorResponse::default())))
    }

    fn verdict<'a>(
        &'a self,
        request: &'a cpb::VerdictRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        let Some(cpb::verdict_request::Cause::Trigger(trigger)) = &request.cause else {
            panic!("it sends nothing that could be refused");
        };
        let act = line(&trigger.trigger.clone().unwrap_or_default());
        if never_answers(&self.0.does) {
            return Box::pin(std::future::pending());
        }
        let (verdict, said) = match lines(&self.0.folder, ACTS).contains(&act) {
            true => (cpb::ReactorVerdict::Skip, "already done"),
            false => (cpb::ReactorVerdict::Deliver, "to be done"),
        };
        note(&self.0.folder, VERDICTS, said);
        let answer = cpb::VerdictResponse {
            verdict: verdict.into(),
            ..cpb::VerdictResponse::default()
        };
        Box::pin(std::future::ready(Ok(answer)))
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a cpb::ReactorRefusal,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        unreachable!("it sends nothing that could be refused")
    }
}

/// The application's components, and the two of its wallet.
fn components(told: &Arc<Told>) -> Registry {
    let wallet = || vec!["wallet".to_string()];
    let described = |name: &str, kind| ComponentDescriptor {
        name: name.to_string(),
        program_version: "1".to_string(),
        kind: Some(kind),
    };
    let journal = Kind::Projector(ProjectorDescriptor {
        input_aggregates: wallet(),
    });
    let clerk = Kind::Reactor(ReactorDescriptor {
        input_aggregates: wallet(),
        ..ReactorDescriptor::default()
    });
    let mut registry = Registry::new();
    let components = Components {
        buy_in: DefaultBuyIn::default(),
        buy_in_wallet_policy: DefaultBuyInWalletPolicy,
        table: DefaultTable::default(),
        table_buy_in_policy: DefaultTableBuyInPolicy,
        wallet: DefaultWallet::default(),
        wallet_buy_in_policy: DefaultWalletBuyInPolicy,
        wallet_table_policy: DefaultWalletTablePolicy,
    };
    registry.with(components).expect("registered");
    let journal = described(JOURNAL, journal);
    (registry.described_projector(journal, Journal(Arc::clone(told)))).expect("registered");
    let clerk = described(CLERK, clerk);
    (registry.reactor(clerk, Clerk(Arc::clone(told)))).expect("registered");
    registry
}

/// The application, started on its file.
struct Started {
    app: App<Arc<FaultyStore<SqliteStore>>>,
    store: Arc<FaultyStore<SqliteStore>>,
    tasks: Tasks,
    told: Arc<Told>,
    sent: u16,
}

fn numbered(aggregate: &str, number: u16) -> Cover {
    let mut root = [7; 16];
    root[..2].copy_from_slice(&number.to_be_bytes());
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(Uuid::from_bytes(root)),
        edition: None,
    }
}

/// The program's file.
fn file(folder: &Path) -> std::path::PathBuf {
    folder.join("buyin.db")
}

impl Started {
    async fn on(told: Told) -> Started {
        let (told, tasks) = (Arc::new(told), Tasks::current());
        let store = store(&file(&told.folder)).await;
        if told.does == "again, and is killed at the fifth step that it saves" {
            store.before_nth(At::Write, 5, |_| std::process::abort());
        }
        let app = App::builder(Arc::clone(&store), components(&told), TokioTime::new())
            .spawn_on(Arc::new(tasks.clone()))
            .start()
            .await;
        Started {
            app: app.expect("the App starts"),
            store,
            tasks,
            told,
            sent: 0,
        }
    }

    /// `command` sent to `stream`, which accepts it.
    async fn sends(&mut self, stream: Cover, command: impl DomainMessage) {
        self.sent += 1;
        let mut id = [self.told.does.len() as u8; 16];
        id[..2].copy_from_slice(&self.sent.to_be_bytes());
        let id = Uuid::from_bytes(id);
        let book = CommandBook::command(stream, pack(&command.to_wire())).with_id(id);
        self.app.handle(book).await.expect("accepted");
    }

    async fn deposits(&mut self, wallet: u16) {
        let deposit = Deposit { cents: 100 };
        self.sends(numbered("wallet", wallet), deposit).await;
    }

    async fn joins(&mut self) {
        let root = |of| numbered("", of).root.expect("a root").value.to_vec();
        let join = JoinTable {
            wallet: root(1),
            cents: 30,
            buy_in: root(3),
        };
        self.sends(numbered("table", 2), join).await;
    }

    /// Nobody is told of what is saved from now on.
    fn tells_nobody(&self) {
        self.tasks.halt_at_the_next_write(&self.store);
    }

    async fn deletes(&self) {
        let request = DeleteStreamRequest {
            stream: Some(numbered("wallet", 1)),
            request_id: Some(Uuid::from_bytes([9; 16])),
            ..DeleteStreamRequest::default()
        };
        let deleted = self.app.delete_stream(&request).await;
        deleted.expect("deleted");
    }

    async fn ends(&self) {
        let request = EndStreamRequest {
            stream: Some(numbered("wallet", 1)),
            request_id: Some(Uuid::from_bytes([9; 16])),
            ..EndStreamRequest::default()
        };
        let ended = self.app.end_stream(&request).await;
        ended.expect("ended");
    }

    async fn stops(self, within: Duration) {
        self.app.shutdown(within).await;
        self.store.inner().close().await.expect("closed");
    }

    /// What it is told to do; one that is to be killed does not come back.
    async fn does(mut self) {
        let does = self.told.does.clone();
        let file = file(&self.told.folder);
        match &*does {
            "deposits" | "ends itself at what it handles" => self.deposits(1).await,
            "deposits again" => self.deposits(1).await,
            "joins" => self.joins().await,
            "joins, and is killed once that is answered" => {
                self.joins().await;
                std::process::abort();
            }
            "joins, and is killed before anybody is told" => {
                self.tells_nobody();
                self.joins().await;
                std::process::abort();
            }
            "joins, and is killed within the save" => {
                let moment = "AFTER INSERT ON events WHEN NEW.sequence = 0";
                ends_at(&file, moment, "sequence").await;
                self.joins().await;
            }
            "joins, and is killed as the policy's position is saved" => {
                let moment =
                    format!("BEFORE INSERT ON positions WHEN NEW.handler = '{STARTS_BUY_INS}'");
                ends_at(&file, &moment, "handler").await;
                self.joins().await;
            }
            "deposits, and is killed as the reactor's position is saved" => {
                let moment = format!("BEFORE INSERT ON positions WHEN NEW.handler = '{CLERK}'");
                ends_at(&file, &moment, "handler").await;
                self.deposits(1).await;
            }
            "deletes the wallet, and is killed before anybody is told" => {
                self.tells_nobody();
                self.deletes().await;
                std::process::abort();
            }
            "ends the wallet, and is killed before anybody is told" => {
                self.tells_nobody();
                self.ends().await;
                std::process::abort();
            }
            "deposits and then deletes, and is killed with both unanswered" => {
                self.deposits(1).await;
                self.deletes().await;
                std::process::abort();
            }
            "is stopped with many events waiting" => {
                for wallet in (1..=STOPPED).chain(1..=STOPPED) {
                    self.deposits(wallet).await;
                }
                return self.stops(Duration::ZERO).await;
            }
            "deposits in many wallets, and is killed with none answered" => {
                for wallet in 1..=MANY {
                    self.deposits(wallet).await;
                }
                std::process::abort();
            }
            again => assert!(again.starts_with("again"), "nothing to do: {again}"),
        }
        self.app.quiet().await;
        self.stops(Duration::ZERO).await;
    }
}

// ------------------------------------------------------- what came of it

/// The lines of `log`, in order.
fn lines(folder: &Path, log: &str) -> Vec<String> {
    let log = std::fs::read_to_string(folder.join(log)).unwrap_or_default();
    log.lines().map(str::to_string).collect()
}

/// What `asked` of the store on the program's file, which no program runs on.
fn stored<T, F>(program: &Program, asked: impl FnOnce(Arc<FaultyStore<SqliteStore>>) -> F) -> T
where
    F: Future<Output = T>,
{
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        let store = store(&file(program.folder())).await;
        let answer = asked(Arc::clone(&store)).await;
        store.inner().close().await.expect("closed");
        answer
    })
}

/// The types of the events that the wallet, the table and the buy-in hold.
fn held(program: &Program) -> [Vec<String>; 3] {
    let streams = [("wallet", 1), ("table", 2), ("buyin", 3)];
    let held = |(aggregate, number)| {
        stored(program, |store| async move {
            let stream = numbered(aggregate, number);
            let at = StreamRef::try_from(&stream).expect("a stream");
            let read = store.read(at, 0, None).await.expect("read");
            read.pages.iter().map(bare).collect()
        })
    };
    streams.map(held)
}

/// Where `handler` is on the wallet `number`, and how many dead letters there are.
fn position(program: &Program, handler: &str, number: u16) -> (u64, usize) {
    stored(program, |store| async move {
        let stream = numbered("wallet", number);
        let stream = StreamRef::try_from(&stream).expect("a stream");
        let position = store.position(PositionKey { handler, stream });
        let position = position.await.expect("read");
        let letters = store.letters(None, None, None, 10).await.expect("read");
        (position, letters.len())
    })
}

/// A buy-in, once it is done.
fn done() -> [Vec<String>; 3] {
    [
        ["Deposited", "Held", "Captured"].map(str::to_string).into(),
        ["SeatRequested", "Seated"].map(str::to_string).into(),
        ["BuyInStarted", "BuyInHeld"].map(str::to_string).into(),
    ]
}

/// The program of these tests, a process of its own where one tells it what to do. By
/// itself it is killed nowhere. Why: what the others say of one that was killed is that
/// it comes to the same.
#[tokio::test(flavor = "multi_thread")]
async fn the_program() {
    if let Some(told) = told() {
        return Started::on(told).await.does().await;
    }
    let whole = tokio::task::spawn_blocking(|| {
        let program = Program::new(PROGRAM);
        program.does("deposits");
        program.does("joins");
        (held(&program), lines(program.folder(), VERDICTS).len())
    });
    assert_eq!(whole.await.expect("run"), (done(), 3));
}

/// A program that has done `does` of the wallet that all else is of.
fn that(does: &str) -> Program {
    let program = Program::new(PROGRAM);
    program.does(does);
    program
}

// ------------------------------------------------------------ the tests

/// K1 (C-1541). Why: this is the crash of every day. The client has his answer, and what
/// his command was to lead to must not hang on whether he sends another. The kill is as
/// early or as late as the handlers happen to be: fifty of them.
#[test]
fn what_a_command_leads_to_comes_after_a_kill_right_after_its_answer() {
    for run in 1..=50 {
        let program = that("deposits");
        program.is_killed("joins, and is killed once that is answered");
        program.does("again");
        assert_eq!(held(&program), done(), "run {run}");
    }
}

/// K2 (C-1541). Why: saved and told to nobody is where only the store knows of it.
#[test]
fn what_was_saved_and_told_to_nobody_is_handled_after_the_next_start() {
    let program = that("deposits");
    program.is_killed("joins, and is killed before anybody is told");
    assert_eq!(held(&program)[1], ["SeatRequested"]);
    program.does("again");
    assert_eq!(held(&program), done());
}

/// K3 (C-1802). Why: an event of which half is there, or a row without its event, would
/// have the next start do what nobody decided; and the client who was not answered sends
/// again.
#[test]
fn a_kill_within_the_save_leaves_nothing_and_the_command_is_accepted_again() {
    let program = that("deposits");
    program.is_killed("joins, and is killed within the save");
    let before = [vec!["Deposited".to_string()], vec![], vec![]];
    assert_eq!(held(&program), before);
    program.does("again");
    assert_eq!(held(&program), before);
    program.does("joins");
    assert_eq!(held(&program), done());
}

/// K4 (C-1541, C-2252). Why: the policy is given its event again, for nobody saved that it
/// had handled it, and its message must not be taken a second time.
#[test]
fn a_message_recorded_before_the_kill_is_recorded_once() {
    let program = that("deposits");
    program.is_killed("joins, and is killed as the policy's position is saved");
    assert_eq!(held(&program)[2][0], "BuyInStarted", "its target has it");
    program.does("again");
    assert_eq!(held(&program), done());
}

/// K5 (C-1541). Why: what a reactor does outside cannot be taken back. A second letter to
/// a customer, or a second payment, is what its verdict is there to prevent.
#[test]
fn a_reactors_act_before_the_kill_is_not_repeated() {
    let program = Program::new(PROGRAM);
    program.is_killed("deposits, and is killed as the reactor's position is saved");
    assert_eq!(lines(program.folder(), ACTS), ["1 0 Deposited"]);
    program.does("again");
    assert_eq!(
        lines(program.folder(), VERDICTS),
        ["to be done", "already done"]
    );
    assert_eq!(lines(program.folder(), ACTS), ["1 0 Deposited"]);
    assert_eq!(position(&program, CLERK, 1), (1, 0));
}

/// K6 (C-1548). Why: no event follows a delete or an end, so a handler that did not hear
/// of it then would keep what it has of that stream for good.
#[test]
fn a_delete_and_an_end_are_told_once_after_the_kill() {
    for (does, over) in [
        (
            "deletes the wallet, and is killed before anybody is told",
            "1 1 StreamDeleted",
        ),
        (
            "ends the wallet, and is killed before anybody is told",
            "1 1 StreamEnded",
        ),
    ] {
        let program = that("deposits");
        program.is_killed(does);
        program.does("again");
        program.does("again");
        let handled = lines(program.folder(), HANDLED);
        assert_eq!(handled, ["1 0 Deposited", over], "{does}");
    }
}

/// K7 (C-0772). Why: the event is gone with its stream. A handler that is given it after
/// that, or stops at its absence, never hears that the stream was deleted.
#[test]
fn a_handler_that_was_behind_a_delete_is_given_the_delete_alone() {
    let program = that("deposits");
    program.is_killed("deposits and then deletes, and is killed with both unanswered");
    program.does("again");
    let handled = lines(program.folder(), HANDLED);
    assert_eq!(handled, ["1 0 Deposited", "1 2 StreamDeleted"]);
}

/// K9 (C-1504). Why: a platform may give a program no time at all to stop, and it does so
/// on every release. Whatever waited then comes with the next one.
#[test]
fn a_thousand_events_that_waited_at_a_stop_with_no_time_are_handled_in_order() {
    let program = that("is stopped with many events waiting");
    assert_eq!(lines(program.folder(), HANDLED), Vec::<String>::new());
    program.does("again");
    let mut handled = lines(program.folder(), HANDLED);
    // Stable: those of one wallet stay as they came.
    let wallet = |line: &String| -> u16 {
        let number = line.split(' ').next().expect("a number");
        number.parse().expect("a number")
    };
    handled.sort_by_key(wallet);
    let each = (1..=STOPPED).flat_map(|wallet| [0, 1].map(|at| format!("{wallet} {at} Deposited")));
    assert_eq!(handled, each.collect::<Vec<_>>());
}

/// K10 (C-1715). Why: a program that ends at one event cannot say so in a dead letter. It is
/// found by its ending at each start, and once it is mended nobody has to look for the
/// event.
#[test]
fn an_event_that_ends_the_program_ends_it_at_each_start_until_it_is_mended() {
    let program = Program::new(PROGRAM);
    program.is_killed("ends itself at what it handles");
    for _ in 0..2 {
        program.is_killed("again, not mended");
        assert_eq!(position(&program, JOURNAL, 1), (0, 0), "no dead letter");
    }
    program.does("again");
    program.does("deposits again");
    let handled = lines(program.folder(), HANDLED);
    assert_eq!(handled, ["1 0 Deposited", "1 1 Deposited"]);
}

/// K12 (BUS-RUN-005). Why: a machine that is short of memory kills a program as it starts,
/// and again. What that start had not done by then is as much there as before.
#[test]
fn a_start_that_is_killed_twice_loses_nothing() {
    let program = Program::new(PROGRAM);
    program.is_killed("deposits in many wallets, and is killed with none answered");
    for _ in 0..2 {
        program.is_killed("again, and is killed at the fifth step that it saves");
    }
    program.does("again");
    let mut handled = lines(program.folder(), HANDLED);
    handled.sort_unstable();
    handled.dedup();
    let mut each: Vec<String> = (1..=MANY).map(|n| format!("{n} 0 Deposited")).collect();
    each.sort_unstable();
    assert_eq!(handled, each);
    for wallet in 1..=MANY {
        for handler in [JOURNAL, CLERK] {
            assert_eq!(position(&program, handler, wallet), (1, 0), "{wallet}");
        }
    }
    let acts = lines(program.folder(), ACTS);
    assert_eq!(acts.len(), usize::from(MANY), "each act once");
}
