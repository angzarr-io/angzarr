//! Two copies of one program at an event of an aggregate that is in the program too, one of
//! them told of it by its commit and the other come to it at its look (ruling 788): what
//! becomes of a refused command and its compensation.
//!
//! Why: in a program that runs alone, an event that came with its commit was handled by
//! nobody before. Over a store that other copies use, that no longer follows.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::BoxFuture;
use tokio::sync::Notify;

use super::direct_tests::{does, message, Does, Live, Rule, World};
use super::feeds_tests::POLICY;
use crate::testing::{FaultyStore, MemoryStore};
use crate::toys::cover;
use crate::v1::Cover;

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
