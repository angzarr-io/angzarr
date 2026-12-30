//! Two copies of one program at an event of an aggregate that is in the program too, one of
//! them told of it by its commit and the other come to it at its look (ruling 788): what
//! becomes of a refused command and its compensation.
//!
//! Why: in a program that runs alone, an event that came with its commit was handled by
//! nobody before. Over a store that other copies use, that no longer follows.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::{BoxFuture, PositionKey, StreamRef};
use tokio::sync::Notify;

use super::direct_tests::{does, event_value, message, notes, Does, Live, Rule, World};
use super::feeds_tests::POLICY;
use super::first_time_tests::{until, Kept};
use crate::testing::{FaultyStore, MemoryStore};
use crate::toys::cover;
use crate::v1::{Cover, DeleteStreamRequest};

/// Until the second copy has looked twice, and is through.
const LOOKS: Duration = Duration::from_secs(30);

/// The policy commands this stock for its order.
const STOCK: u128 = 7;
/// What it compensates a refusal with, in the order.
const DECLINED: u64 = 99;

/// Two copies of a program, order, stock and a policy between them, over one store. The
/// first has handled the order's event since its commit, and the second at its look.
struct Copies {
    copies: [World; 2],
    stores: [Arc<FaultyStore<Arc<FaultyStore<MemoryStore>>>>; 2],
}

impl Copies {
    fn new() -> Copies {
        let copies = [(); 2].map(|()| {
            let rule = Rule::new((POLICY, "order"), |value, _| match value {
                DECLINED => Vec::new(),
                _ => vec![does("stock", STOCK, value)],
            });
            let rule = rule.sending("test.order.v1.Note");
            let rule = rule.refused(|_| Some(message("order", "Note", DECLINED)));
            World::trying(2, [rule])
        });
        let stores =
            [(); 2].map(|()| Arc::new(FaultyStore::new(Arc::clone(&copies[0].store)).shared()));
        Copies { copies, stores }
    }

    /// What the first's target does with the command, once `gate` lets it, and then nothing
    /// else but take it; what the second's does with it.
    fn meet(&self, gate: &Arc<Notify>, so: [Does; 2]) {
        let [first, second] = so;
        let held = Mutex::new(Some(Arc::clone(gate)));
        let chance = move |to: Cover| -> BoxFuture<'static, Does> {
            let gate = match &*to.aggregate {
                "stock" => held.lock().unwrap().take(),
                _ => None,
            };
            Box::pin(async move {
                match gate {
                    None => Does::Takes,
                    Some(gate) => {
                        gate.notified().await;
                        first
                    }
                }
            })
        };
        assert!(self.copies[0].desk.chance.set(Box::new(chance)).is_ok());
        self.copies[1]
            .desk
            .answers(&cover("stock", STOCK), [second]);
    }

    /// The order's event, told to the first by its commit, and the second's looks at it.
    async fn run(&self) -> Vec<Live> {
        let mut lives = Vec::new();
        for (copy, store) in self.copies.iter().zip(&self.stores) {
            lives.push(copy.started_over(store).await);
        }
        self.copies[0]
            .records_in(&*self.stores[0], ("order", 1), 10)
            .await;
        tokio::time::sleep(LOOKS).await;
        lives
    }

    fn recorded(&self) -> [Vec<u64>; 2] {
        [("order", 1), ("stock", STOCK)].map(|(of, n)| self.copies[0].recorded(of, n))
    }
}

/// Why (788, HANDLER-REFUSED-002): the target keeps the first copy waiting for so long that
/// the second comes to the event, is refused, and compensates. The first then tries its
/// command again, and the target would take it now: command and compensation would both stand.
#[tokio::test(start_paused = true)]
async fn a_copy_does_not_send_again_what_the_other_was_refused_and_compensated_meanwhile() {
    let two = Copies::new();
    let gate = Arc::new(Notify::new());
    two.meet(&gate, [Does::Away, Does::Refuses]);
    let lives = two.run().await;
    assert_eq!(two.recorded(), [vec![10, DECLINED], vec![]], "compensated");
    gate.notify_one();
    for live in &lives {
        live.quiet().await;
    }
    assert_eq!(two.recorded(), [vec![10, DECLINED], vec![]]);
    assert_eq!(two.copies[0].letters(), []);
}

/// Why (788, HANDLER-REFUSED-002): the first copy is refused, and before it has said that it
/// compensates the second's command is taken and its event done. Compensated now, what
/// stands would be declined.
#[tokio::test(start_paused = true)]
async fn a_copy_compensates_nothing_that_the_other_had_taken_meanwhile() {
    let two = Copies::new();
    let gate = Arc::new(Notify::new());
    gate.notify_one();
    two.meet(&gate, [Does::Refuses, Does::Takes]);
    let noted = Arc::new(Notify::new());
    let held = Arc::clone(&noted);
    two.stores[0].hold_note(async move { held.notified().await });
    let lives = two.run().await;
    assert_eq!(two.recorded(), [vec![10], vec![10]], "taken");
    noted.notify_one();
    for live in &lives {
        live.quiet().await;
    }
    assert_eq!(two.recorded(), [vec![10], vec![10]]);
    assert_eq!(two.copies[0].letters(), []);
}

/// Where the policy sends a note for its order's event, after its command.
const NOTED: u128 = 9;

/// What becomes of the order between the end of the copy that compensated and the slower
/// copy's command.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Order {
    Stands,
    Deleted,
}

/// A copy at the order's event since its commit, its policy at work until `goes_on`, over
/// `store`.
async fn slow<S: Kept>(store: &Arc<FaultyStore<Arc<S>>>, goes_on: &Arc<Notify>) -> (World, Live) {
    let copy = World::trying(2, [noting().working_until(goes_on)]);
    let live = copy.started_over(store).await;
    copy.records_in(&**store, ("order", 1), 10).await;
    until("it is asked", async || copy.asked(POLICY) == [10]).await;
    (copy, live)
}

/// The policy, which sends a command and then a note, and compensates a refusal.
fn noting() -> Rule {
    let rule = Rule::new((POLICY, "order"), |value, _| match value {
        10 => vec![does("stock", STOCK, value), notes("stock", NOTED, value)],
        _ => Vec::new(),
    });
    let rule = rule.sending("test.order.v1.Note");
    rule.refused(|_| Some(message("order", "Note", DECLINED)))
}

async fn is_deleted<S: Kept>(copy: &World, store: &FaultyStore<Arc<S>>) {
    let request = DeleteStreamRequest {
        stream: Some(cover("order", 1)),
        request_id: Some(crate::toys::another_id()),
        ..DeleteStreamRequest::default()
    };
    let deleted = copy.kernel.delete_stream(store, &request).await;
    deleted.expect("deleted");
}

/// Why (788, HANDLER-REFUSED-002): the other copy was refused, noted that, compensated, and
/// died before its event was done. If the order is deleted then, the compensation goes with
/// it, and a command sent now would stand for good, with nothing to undo it. The delete
/// itself is told next.
async fn after_a_copy_that_died<S: Kept>(store: S, order: Order) {
    let store = Arc::new(store);
    let [mine, others] = [(); 2].map(|()| Arc::new(FaultyStore::new(Arc::clone(&store)).shared()));
    let goes_on = Arc::new(Notify::new());
    let (first, live) = slow(&mine, &goes_on).await;

    let other = World::trying(2, [noting()]);
    other.desk.answers(&cover("stock", STOCK), [Does::Refuses]);
    other.desk.answers(&cover("stock", NOTED), [Does::Hangs]);
    let dies = other.started_over(&others).await;
    let at_its_note = async || !other.desk.reached(&cover("stock", NOTED)).is_empty();
    until("it has compensated", at_its_note).await;
    dies.crash().await;
    assert_eq!(values(&*store, ("order", 1)).await, [10, DECLINED]);

    if order == Order::Deleted {
        is_deleted(&first, &mine).await;
    }
    goes_on.notify_one();
    let done = async || position(&*store).await == 2 + u64::from(order == Order::Deleted);
    until("all is handled", done).await;
    live.quiet().await;
    let sent = first.desk.reached(&cover("stock", STOCK));
    assert_eq!(sent, [], "{order:?}");
    assert_eq!(values(&*store, ("stock", STOCK)).await, [0_u64; 0]);
    assert_eq!(first.alerts(), 0);
}

/// Why: nobody was refused, so nobody compensated: that the order is gone is no reason to
/// withhold what its event asked for.
async fn after_nobody<S: Kept>(store: S) {
    let store = Arc::new(FaultyStore::new(Arc::new(store)).shared());
    let goes_on = Arc::new(Notify::new());
    let (first, live) = slow(&store, &goes_on).await;
    is_deleted(&first, &store).await;
    goes_on.notify_one();
    until("all is handled", async || position(&*store).await == 2).await;
    live.quiet().await;
    assert_eq!(values(&*store, ("stock", STOCK)).await, [10]);
    assert_eq!(first.alerts(), 0);
}

/// The value of each event of a stream.
async fn values<S: Kept>(store: &S, (aggregate, n): (&str, u128)) -> Vec<u64> {
    let stream = cover(aggregate, n);
    let stream = StreamRef::try_from(&stream).expect("a stream");
    let read = angzarr_ports::EventRead::read(store, stream, 0, None).await;
    read.expect("read").pages.iter().map(event_value).collect()
}

/// Where the policy stands on the order.
async fn position<S: Kept>(store: &S) -> u64 {
    let stream = cover("order", 1);
    let at = PositionKey {
        handler: POLICY,
        stream: StreamRef::try_from(&stream).expect("a stream"),
    };
    store.position(at).await.expect("read")
}

/// Each of them, on a store of its own that `fresh` makes.
async fn each_order<S: Kept>(fresh: impl AsyncFn() -> S) {
    after_nobody(fresh().await).await;
    for order in [Order::Stands, Order::Deleted] {
        after_a_copy_that_died(fresh().await, order).await;
    }
}

/// Why: see [`after_a_copy_that_died`] and [`after_nobody`].
#[tokio::test(start_paused = true)]
async fn a_command_whose_compensation_a_delete_took_is_not_sent() {
    each_order(async || MemoryStore::new()).await;
}

/// Why: as in memory; this is the store that several copies of a program share.
#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_whose_compensation_a_delete_took_is_not_sent_over_postgres() {
    each_order(crate::server_tests::store).await;
}
