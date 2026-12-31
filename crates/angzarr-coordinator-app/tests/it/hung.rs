//! A program beside its coordinator that hangs: held by the system, so that its
//! connection stays open and nothing is answered. What Kubernetes would hear, and what the
//! shop's customers do.

use angzarr_embedded::v1::RuntimeCondition;

use crate::callers::says;
use crate::program::{Program, health, until};
use crate::world::{Broker, PAYMENTS, World};

const COMPONENT: &str = "angzarr-component-liveness";
const UPCASTER: &str = "angzarr-upcaster-liveness";
const READY: &str = "angzarr-readiness";

/// C-2560, C-2561 and C-2563 with the shop's order: the program that hangs is told of by a
/// name of its own, and the coordinator is ready or not as the program is needed; alive
/// it is throughout. Once the program goes on, so do the customers, with no restart.
///
/// Why: Kubernetes restarts what the probe of each container names. Told of the wrong one,
/// or of the coordinator, it would restart what works, and leave what hangs.
// @spec C-2560, C-2561, C-2563
#[tokio::test(flavor = "multi_thread")]
async fn whoever_runs_a_program_that_hangs_is_told_which() {
    let mut world = World::open("hung", Broker::nats()).await;
    world.callers.receives("lamp", 100).await;
    let beside = world.socket_of("order-upcaster");
    let named = beside.to_string_lossy().to_string();
    let upcaster = world.program("agg-order-upcaster", &beside);
    world.settings.push(("ANGZARR_UPCASTER_SOCKET", named));
    world.stop("order").await;
    world.start("order");
    world.works("order").await;
    let at = world.management("order");
    let told = async |component, upcaster, ready| {
        let all = async || {
            let seen = [
                health(at, COMPONENT).await?,
                health(at, UPCASTER).await?,
                health(at, READY).await?,
            ];
            assert_eq!(health(at, "angzarr-liveness").await, Some(true));
            (seen == [component, upcaster, ready]).then_some(())
        };
        until("all of it is told", all).await;
    };
    let away = RuntimeCondition::UpcasterUnavailable;
    until("its upcaster is there", async || {
        says(at, away).await.filter(|away| !away)
    })
    .await;
    told(true, true, true).await;

    hangs(world.process("order"), true);
    told(false, true, false).await;
    hangs(world.process("order"), false);
    told(true, true, true).await;
    world.callers.orders(1, "lamp", 1).await;

    hangs(&upcaster, true);
    told(true, false, true).await;
    assert_eq!(says(at, away).await, Some(true));
    world.callers.orders(2, "lamp", 1).await;
    hangs(&upcaster, false);
    told(true, true, true).await;
    assert_eq!(world.reserved("lamp", 2).await, [1, 1]);
    drop(upcaster);
    world.close().await;
}

/// C-2560 with the shop's ingester, whose program is called for no work: it hangs, is told
/// of, and is well once it goes on.
///
/// Why: nobody waits for an ingester. One that stands still is payments that nobody hears
/// of, and only this says so.
#[tokio::test(flavor = "multi_thread")]
async fn an_ingesters_program_that_hangs_is_told_of_too() {
    let mut world = World::open("hung_ingester", Broker::nats()).await;
    // One that has nothing to say.
    let bank = crate::ports::free();
    let (_runs, _) = crate::payments::bank(bank).await;
    let told_of = vec![("BANK", bank.to_string())];
    world.adds(PAYMENTS, PAYMENTS, told_of).await;
    let at = world.management(PAYMENTS);
    let told = async |world: &mut World, well: bool| {
        until("it is told of", async || {
            if well {
                world.tended(PAYMENTS);
            }
            health(at, COMPONENT).await.filter(|told| *told == well)
        })
        .await;
    };
    told(&mut world, true).await;
    hangs(world.process(PAYMENTS), true);
    told(&mut world, false).await;
    assert_eq!(health(at, "angzarr-liveness").await, Some(true));
    hangs(world.process(PAYMENTS), false);
    told(&mut world, true).await;
    world.kill(PAYMENTS);
    world.close().await;
}

/// `program` held by the system where it stands, or, not `held`, going on: it answers
/// nothing and its connections stay open, as those of a program that hangs.
pub fn hangs(program: &Program, held: bool) {
    program.signalled(if held { libc::SIGSTOP } else { libc::SIGCONT });
}
