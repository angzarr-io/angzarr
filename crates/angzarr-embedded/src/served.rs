//! A bus's handlers through the kernel ([`super::super::bus`]): a served
//! projector's item, retried and dead-lettered by its class;
//! and a served policy's step through the transactional outbox, as the
//! distributed coordinator takes one (angzarr-project's
//! `docs/design/policies.md` §5): the stamped outputs written to the outbox
//! with the policy's position past the trigger in one write, then relayed
//! (each a step in its target), each cleared once its step is done. A
//! served process manager's step writes its events, position and outbox
//! entries in one write.

use angzarr_ports::{tombstone, Message, Outbox, OutboxEntry};

use angzarr_bus::Answer as BusAnswer;

use super::*;
use crate::driver::Driver;
use crate::policy::Returned;
use crate::registry::ProcessManagerEntry;
use crate::snapshot_policy::StepState;
use crate::store::{step_mark, Parking, Stands, Stepped};

impl Kernel {
    /// One registered policy a bus serves (`policy`) on
    /// one event of `source` (`page`, as stored): upcast, reacted to, its
    /// outputs checked and stamped ([`Run::orders`]) and written to the
    /// outbox with the policy's position past the event, in one write; then
    /// relayed; what they wrote is the bus's to hand on. A framework
    /// meta-event is never a trigger: its position is written alone. The
    /// step is `sampled` (its host's, [`Sampled::at`]). Failed before the write, the position is
    /// where the failure left it (past the event when its bug is
    /// dead-lettered and the kernel moves past bugs); failed in the relay,
    /// the position is past the event and an entry not done stays pending
    /// ([`Kernel::relay_served`]), and of its outputs' failures a store
    /// failure is answered whatever failed before it, else the first
    /// ([`keep_failure`]). A write another instance covered (it
    /// moved the position past the event: [`StoreError::covers_mark`]) is
    /// the step done, with nothing of its own written or relayed.
    pub(crate) async fn react_served<S: Store + Outbox>(
        &self,
        store: &S,
        policy: &PolicyEntry,
        (source, recorded): (&Cover, impl Into<Stands>),
        (page, typed): (&EventPage, Option<&Message>),
        (sampled, driver): (Sampled, Driver),
    ) -> Result<Recorded, Failure<Infallible>> {
        let letters = CallLetters::new(self.settings.dead_letters(), Some(sampled.now));
        let mut port = self.port(store, &letters);
        port.keep_typed(source, std::slice::from_ref(page), &[typed.cloned()]);
        let mut run = Run::new(self, &sampled, &letters).driven_by(driver);
        let recorded = recorded.into();
        let owner = OutboxOwner::Policy(policy);
        let earlier = run.relay_owed_first(&mut port, owner).await;
        let marked = (source, recorded, page);
        let reacted = (self.react_outboxed(&mut port, run, policy, marked)).await;
        let reacted = owed_first(policy.name(), earlier, reacted);
        // What the step raised and did not keep yet (its policy's bug with
        // the position held, its answer refused) has no caller left: kept
        // in the store, placed at the trigger, as an inline step's is. A
        // store failure keeping it is the step's answer over its own
        // failure: a lost letter is never hidden behind the failure it
        // records.
        let kept = port
            .write_letters(Some((source, page.plain_sequence())))
            .await;
        let reacted = match kept {
            Ok(()) => reacted,
            Err(e) => Err(keep_failure(
                reacted.err(),
                Failure::Kernel(KernelError::Store(e)),
            )),
        };
        match lettered(reacted.map(Handled::Applied), letters.take())? {
            Handled::Applied(recorded) => Ok(recorded),
            Handled::Duplicate(..) => unreachable!("a served policy answers what it recorded"),
        }
    }

    /// [`Kernel::react_served`] on `port`, in `run`, on `page` of `source`:
    /// its position and its outputs' entries in one write
    /// ([`StorePort::write_managed`], appending nothing), its outputs then
    /// relayed as a process manager's are ([`Run::relay_entries`]).
    async fn react_outboxed<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        mut run: Run<'_>,
        policy: &PolicyEntry,
        (source, recorded, page): (&Cover, Stands, &EventPage),
    ) -> Result<Recorded, Failure<Infallible>> {
        let next = page.plain_sequence() + 1;
        let position = [Advance {
            handler: policy.name(),
            stream: source,
            held: recorded.next,
            next,
            unfinished: recorded.unfinished,
        }];
        let store_failed = |e| Failure::Kernel(KernelError::Store(e));
        // A stream no mark can name fails the step before it is run.
        position[0].mark().map_err(store_failed)?;
        let owner = policy.name();
        if angzarr_router::page_event(page).is_none() || tombstone::is(page) {
            // Landed or covered, the step is done.
            let none = (source, 0, &[][..], StepState::NONE);
            let marked = port.write_managed(owner, none, Some(&position[0]), (&[], &[]));
            marked.await.map_err(store_failed)?;
            return Ok(Recorded::default());
        }
        let book = (self.upcast_trigger(source, page).await).map_err(Failure::Kernel)?;
        let orders = (run.orders(port, policy, &book, &position).await)
            .map_err(|error| downstream((Vec::new(), error)))?;
        let entries: Vec<OutboxEntry> = (orders.iter())
            .map(|order| process_manager::entry(owner, order))
            .collect();
        let none = (source, 0, &[][..], StepState::NONE);
        let wrote = port.write_managed(owner, none, Some(&position[0]), (&entries, &[]));
        match wrote.await.map_err(store_failed)? {
            Stepped::Landed => {}
            // Another instance served the trigger (its outputs its own, in
            // the outbox): nothing of this step's is owed, and none of its
            // outputs is relayed.
            Stepped::Covered => return Ok(Recorded::default()),
        }
        let policy = OutboxOwner::Policy(policy);
        let relayed = run.relay_entries(port, policy, &book, orders, &entries, &[]);
        let relayed = relayed.await;
        self.settled(run, port, relayed).await
    }

    /// Relay every entry `owner`, a policy or a process manager a bus
    /// serves, left owed in the outbox (written with its position, not yet
    /// delivered: a crash, or a step that failed and may be run again),
    /// each as its step relays one, its trigger upcast as the step's was
    /// ([`Run::relay_owed_of`]), `sampled`. An
    /// entry whose trigger does not upcast stays owed, unrelayed
    /// (upcasting.md §5: what needs the upcaster stays queued). Only a
    /// store failure is answered, the relay's reads', one inside a relayed
    /// step or one keeping its dead letters, whatever failed before it, and
    /// an upcaster that could not be reached ([`Self::settled_on_open`]);
    /// the entry stays owed unless its step gave up at the retry cap. A
    /// step's own failure is the kernel's, dead-lettered or left owed, and
    /// answered `Ok`.
    pub(crate) async fn relay_served<S: Store>(
        &self,
        store: &S,
        owner: OutboxOwner<'_>,
        sampled: Sampled,
    ) -> Result<(), KernelError> {
        let letters = CallLetters::new(self.settings.dead_letters(), Some(sampled.now));
        let mut port = self.port(store, &letters);
        let mut run = Run::new(self, &sampled, &letters);
        let relayed = run.relay_owed_of(&mut port, owner).await;
        self.settled_on_open(run, (&mut port, owner.name()), relayed)
            .await
    }

    /// What every outbox owner (a registered policy or process manager)
    /// owes in `store`, resent, once: the host's
    /// resend, which it drives on its own clock, so an owner with no
    /// further traffic still delivers its owed outputs (the owner's
    /// ruling). An owed output is otherwise sent again only at its owner's
    /// next step or when its subscription is next opened.
    ///
    /// The owners are those the runtime's memory knows owe, each relayed as opening its
    /// subscription relays it ([`Kernel::relay_served`], one sample of the
    /// kernel's time each): each target's entries in their order, one that
    /// fails again holding the target's later ones unsent behind it, still
    /// owed and logged as owed ([`crate::log::output_owed`]), a step's own
    /// failure logged ([`crate::log::relay_failed`]) and answered `Ok`. An
    /// owner found owing nothing is forgotten. Each owner's own failure (a
    /// store's, or an upcaster not reached) is logged too, naming it; of
    /// them, a store lost for good is answered, else the first; every
    /// owner is relayed whatever failed before it.
    ///
    /// It waits on nothing: the host calls it when a resend is due, on its
    /// own clock and backoff, told when an owner is left owing
    /// ([`RuntimeMemory::on_owing`]), until [`RuntimeMemory::resend_done`];
    /// [`RuntimeMemory::start_resend`] keeps one such resend running.
    pub async fn resend_owed<S: Store>(&self, store: &S) -> Result<(), KernelError> {
        let mut failed: Option<KernelError> = None;
        for name in self.memory.owing_owners() {
            // Only the registry's owners run, so each that owes is its.
            let Some(owner) = self.registry().outbox_owner(&name) else {
                continue;
            };
            let sampled = Sampled::at(self.time());
            let Err(error) = self.relay_served(store, owner, sampled).await else {
                continue;
            };
            crate::log::relay_failed(&name, &error);
            let kept = failed.as_ref().map(angzarr_bus::Lost::is_lost);
            if kept.is_none() || (kept == Some(false) && angzarr_bus::Lost::is_lost(&error)) {
                failed = Some(error);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// What opening a subscription answers of `relayed`, the owed work it
    /// relayed in `run`, once settled ([`Self::settled`]): a store failure,
    /// a relayed step's or one keeping the dead letters the steps raised,
    /// whatever failed before it (owner's rulings, 2026-12-12, "store wins
    /// everywhere"); and an upcaster that could not be reached, UNAVAILABLE
    /// `ANGZARR_REASON_UPCASTER_UNAVAILABLE`, what needed it left owed
    /// (upcasting.md §5), once the letters are kept. A step's own failure
    /// is the kernel's, dead-lettered or left owed, answered `Ok` and
    /// logged ([`crate::log::relay_failed`]), naming `owner`.
    async fn settled_on_open<S: Store>(
        &self,
        run: Run<'_>,
        (port, owner): (&mut StorePort<'_, S>, &str),
        relayed: Result<(), Failed>,
    ) -> Result<(), KernelError> {
        let failed = match self.settled(run, port, relayed).await {
            Err(Failure::Downstream(downstream)) => Some(downstream.error),
            _ => None,
        };
        let unreached = match failed {
            Some(StepError::Kernel(error @ KernelError::Store(_))) => return Err(error),
            Some(StepError::Kernel(
                error @ KernelError::Upcast {
                    error: crate::UpcastError::Unavailable { .. },
                    ..
                },
            )) => Some(error),
            Some(own) => {
                crate::log::relay_failed(owner, &own);
                None
            }
            None => None,
        };
        port.write_letters(None).await.map_err(KernelError::Store)?;
        unreached.map_or(Ok(()), Err)
    }

    /// `page` of `source` as its aggregate's upcaster has it now, as the book
    /// a policy is handed: the event, or its split's parts (decision
    /// 14.123).
    async fn upcast_trigger(
        &self,
        source: &Cover,
        page: &EventPage,
    ) -> Result<EventBook, KernelError> {
        let book = |pages| EventBook {
            cover: Some(source.clone()),
            pages,
            ..EventBook::default()
        };
        (self.registry().catalog())
            .upcast_pages(&source.aggregate, vec![page.clone()])
            .await
            .map(book)
            .map_err(|error| KernelError::Upcast {
                stream: Box::new(source.clone()),
                error,
            })
    }

    /// What `run`'s relayed steps recorded, or the relay's failure: what
    /// they wrote reaches its readers by the bus.
    async fn settled<S: Store>(
        &self,
        run: Run<'_>,
        port: &mut StorePort<'_, S>,
        relayed: Result<(), Failed>,
    ) -> Result<Recorded, Failure<Infallible>> {
        let letters = run.letters;
        let recorded = run.recorded;
        relayed.map_err(downstream)?;
        match self
            .finish(Handled::Applied(recorded), port, letters, None)
            .await?
        {
            Handled::Applied(recorded) => Ok(recorded),
            Handled::Duplicate(..) => unreachable!("a relay answers what it recorded"),
        }
    }

    /// A projector a bus serves (`name`, `handler`) handed `book` once, its
    /// payloads in memory as `handed` holds them,
    /// its failure classed as an inline projector's is, by the one
    /// classifier ([`project_once`]: a panic or its own ABORTED is its
    /// bug): a retryable one held (the bus retries it, on its delay), but
    /// on its `last` attempt dead-lettered at its cap (`attempt` its
    /// retries so far); any other dead-lettered at once. Its letter is
    /// kept in the store, placed at `at`, stamped `now`. Failed, the
    /// failure as the bus settles it: passed, its letter kept and its
    /// failure setting SKIP, or the run not decoding (decision 14.163);
    /// else held. Under PARK and HALT the letter kept parks the stream in
    /// the same write (its park mark, decision 14.168), and the bus holds
    /// it, handing nothing more while the mark names a letter
    /// ([`Kernel::stopped`]). A store lost for good keeping the
    /// letter is [`Answer::Lost`]: the bus ends its serve on it (decision
    /// 14.164).
    pub(crate) async fn project_served<S: Store>(
        &self,
        store: &S,
        (name, handler): (&str, &dyn ProjectorService),
        (book, handed): (&EventBook, Handed),
        (at, attempt, last): (Option<(&Cover, u64)>, u32, bool),
        (now, driver): (prost_types::Timestamp, Driver),
    ) -> Result<(), BusAnswer> {
        let request = cpb::ProjectRequest {
            events: Some(book.clone()),
            resequenced: false,
        };
        let projected = match (driver.moves_past(), self.sync_deadline()) {
            // Driven, a projector is bounded by the SIMPLE deadline: one
            // that has not answered by then holds its work owed, and the
            // call returns.
            (false, Some(deadline)) => {
                let bounded = within(
                    project_once(name, handler, &request, &handed),
                    self.time(),
                    deadline,
                );
                match bounded.await {
                    Some(projected) => projected,
                    None => {
                        let cover = book.cover.clone().unwrap_or_default();
                        self.memory.hold(name, &cover);
                        let passed = crate::sync::DeadlinePassed { deadline };
                        let code = angzarr_proto::google::rpc::Code::DeadlineExceeded;
                        return Err(BusAnswer::Held(angzarr_bus::Fault::of(
                            Report::of(&passed),
                            code,
                        )));
                    }
                }
            }
            _ => project_once(name, handler, &request, &handed).await,
        };
        if !driver.moves_past() {
            // Driven, no park mark is written (see `crate::driver`): a
            // stream whose work stays owed after a failure, retryable or
            // dead-lettered, is held in the runtime's memory until it is
            // handed (decision 14.165), so the projector's readiness names
            // it.
            let cover = book.cover.clone().unwrap_or_default();
            match &projected {
                Ok(_) => self.memory.release(name, &cover),
                Err(_) => self.memory.hold(name, &cover),
            }
        }
        let (error, retryable) = match projected {
            Ok(_) => return Ok(()),
            Err(failed) => failed,
        };
        let error = KernelError::Router(error);
        let failure = crate::error::fault_of_kernel(&error);
        // A retryable failure is held while retries remain; driven, none
        // do, and it is kept by no letter (see `crate::driver`).
        if retryable && (!last || !driver.moves_past()) {
            return Err(BusAnswer::Held(failure));
        }
        let letters = CallLetters::new(self.settings.dead_letters(), Some(now));
        let payload = Payload::RejectedEvents(book.clone());
        let component = Component::projector(name);
        match retryable {
            true => write_at_cap(&letters, payload, component, Cause::Kernel(&error), attempt),
            false => dead_letter::write(&letters, payload, component, Cause::Kernel(&error)),
        }
        if !driver.moves_past() {
            // Driven, the bug is lettered and its work owed: held, no
            // setting followed (see `crate::driver`).
            let mut port = self.port(store, &letters);
            return match port.write_letters(None).await {
                Ok(()) => Err(BusAnswer::Held(failure)),
                Err(error) => Err(store_failed(error)),
            };
        }
        let mut port = self.port(store, &letters);
        let passes = self.projector_passes(name, &failure.cause);
        let park = match (passes, at) {
            (false, Some((stream, _))) => Some(Parking {
                handler: name,
                stream,
                at: None,
            }),
            _ => None,
        };
        let parks = park.is_some();
        match port.park_letters(at, park).await {
            Ok(()) if passes => Err(BusAnswer::Passed(failure)),
            Ok(()) => {
                if parks {
                    self.alert_halted(&mut port, name).await;
                }
                Err(BusAnswer::Held(failure))
            }
            Err(error) => Err(store_failed(error)),
        }
    }

    /// One process manager a bus serves (`manager`, never one of the
    /// registry's) on one event of `source` (`page`, as stored, the
    /// position held at `recorded`): its step as an inline one's
    /// ([`Run::run_manager`]: upcast, its instance read, its answer checked
    /// and written with its position past the event and its outputs in the
    /// outbox, in one write, then each output sent and its entry cleared),
    /// then what it wrote settled, as after [`Kernel::handle`]. A framework
    /// meta-event is never a trigger: its position is written alone. A
    /// write another instance covered is the step done.
    pub(crate) async fn manage_served<S: Store + Outbox>(
        &self,
        store: &S,
        manager: &ProcessManagerEntry,
        (source, recorded): (&Cover, impl Into<Stands>),
        (page, typed): (&EventPage, Option<&Message>),
        (sampled, driver): (Sampled, Driver),
    ) -> Result<Recorded, Failure<Infallible>> {
        let letters = CallLetters::new(self.settings.dead_letters(), Some(sampled.now));
        let mut port = self.port(store, &letters);
        port.keep_typed(source, std::slice::from_ref(page), &[typed.cloned()]);
        let mut run = Run::new(self, &sampled, &letters).driven_by(driver);
        let recorded = recorded.into();
        if angzarr_router::page_event(page).is_none() {
            let position = Advance {
                handler: &manager.name,
                stream: source,
                held: recorded.next,
                next: page.plain_sequence() + 1,
                unfinished: recorded.unfinished,
            };
            // Landed or covered, the step is done.
            let marked = step_mark(store, &position).await;
            return marked
                .map(|_| Recorded::default())
                .map_err(|e| Failure::Kernel(KernelError::Store(e)));
        }
        let earlier = (run.relay_owed_first(&mut port, OutboxOwner::Manager(manager))).await;
        let stepped = match run.parts(source, page, &[]).await {
            Ok(parts) => {
                let step = run.run_manager(&mut port, manager, source, (recorded, &parts), &[]);
                step.await
            }
            Err(failed) => Err(failed),
        };
        let settled = self.settled(run, &mut port, stepped).await;
        owed_first(&manager.name, earlier, settled)
    }

    /// Keep the dead letter of `component`'s (a subscription's) delivery at
    /// `sequence` of `stream`, waiting on `missing`, which no source has
    /// ([`KernelError::PredecessorMissing`]), placed at the delivery.
    pub(crate) async fn missing_served<S: Store>(
        &self,
        store: &S,
        component: Component<'_>,
        (stream, sequence, missing): (&Cover, u64, u64),
        now: prost_types::Timestamp,
    ) -> Result<(), StoreError> {
        let letters = CallLetters::new(self.settings.dead_letters(), Some(now));
        let error = KernelError::PredecessorMissing {
            stream: Box::new(stream.clone()),
            sequence,
            missing,
        };
        let payload = Payload::RejectedEvents(EventBook {
            cover: Some(stream.clone()),
            ..EventBook::default()
        });
        dead_letter::write(&letters, payload, component, Cause::Kernel(&error));
        let mut port = self.port(store, &letters);
        port.write_letters(Some((stream, sequence))).await
    }
}

impl Run<'_> {
    /// `delivered`, refused with `rejected`: its policy's HandleRefusal
    /// answers as React does (decision 14.140), its outputs checked and
    /// stamped ([`Run::handle_refusal`]), which replace the refused
    /// command's outbox `entry` in one write, and are relayed in turn.
    /// HandleRefusal's failure is the policy's bug, the refused command
    /// dead-lettered and its entry cleared, the letter parking the
    /// trigger's stream as the policy's failure setting says
    /// ([`Run::parked_after`]; decision 14.168). Of the failures, a store failure
    /// whatever failed before it, else the first ([`keep_failure`]); the
    /// entry is done either way.
    pub(super) async fn translated<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        policy: &PolicyEntry,
        event: &EventBook,
        entry: &OutboxEntry,
        refused: (&Returned, &Identified),
    ) -> Option<StepError> {
        let store = |e| Some(StepError::Kernel(KernelError::Store(e)));
        let (_, delivered) = refused;
        let orders = match self.handle_refusal(policy, event, refused).await {
            Ok(orders) => orders,
            Err(failed) => {
                let trigger = trigger_of(delivered);
                let at = process_manager::placed_at(&trigger);
                let park = self.parked_after(policy.name(), at);
                let cleared = port.clear_entry(policy.name(), &entry.id, (at, park), true);
                if let Err(e) = cleared.await {
                    return store(e);
                }
                if park.is_some() {
                    self.alert_halted(port, policy.name()).await;
                }
                return Some(failed);
            }
        };
        let replacing: Vec<OutboxEntry> = orders
            .iter()
            .map(|order| process_manager::entry(policy.name(), order))
            .collect();
        let swap = port.replace_entry(policy.name(), &entry.id, &replacing);
        match swap.await {
            Ok(()) => {}
            // Another relay recorded this refusal first.
            Err(e) if matches!(e.first(), StoreError::NotPending { .. }) => return None,
            Err(e) => return store(e),
        }
        let policy = OutboxOwner::Policy(policy);
        let relayed = self.relay_entries(port, policy, event, orders, &replacing, &[]);
        Box::pin(relayed).await.err().map(|(_, error)| error)
    }
}

/// The trigger `delivered`, a policy's reaction, answers.
fn trigger_of(delivered: &Identified) -> EventRef {
    delivered.causation().cloned().unwrap_or_default()
}

/// `stepped`, a served step's answer, with what sending its owner's owed
/// outputs first came to ([`Run::relay_owed_first`], `earlier`): a store
/// lost for good there (a cascade whose first is one too) is the step's
/// answer, whatever failed in the step, so the serve ends on it (decision 14.164); any other failure is
/// logged, naming `owner` ([`crate::log::relay_failed`]), its output owed
/// again, and the step's answer stands, since that failure is the earlier
/// trigger's output's, reported when it was first left owed.
fn owed_first(
    owner: &str,
    earlier: Result<(), Failed>,
    stepped: Result<Recorded, Failure<Infallible>>,
) -> Result<Recorded, Failure<Infallible>> {
    match earlier {
        Ok(()) => stepped,
        Err((_, StepError::Kernel(error @ KernelError::Store(_))))
            if error.lost_cause().is_some() =>
        {
            Err(keep_failure(stepped.err(), Failure::Kernel(error)))
        }
        Err((_, own)) => {
            crate::log::relay_failed(owner, &own);
            stepped
        }
    }
}

/// What a bus is answered for a step that failed on `error`, a store
/// failure: [`BusAnswer::Lost`] for a store lost for good (decision
/// 14.164, a cascade whose first is one too), its serve to end on it;
/// held, as the kernel's store failure, for any other.
pub(crate) fn store_failed(error: StoreError) -> BusAnswer {
    match error.first() {
        StoreError::Lost { cause } => BusAnswer::Lost(cause.clone()),
        _ => BusAnswer::Held(crate::error::fault_of_kernel(&KernelError::Store(error))),
    }
}

/// `work`'s output, or `None` once `deadline` has passed on `time` first.
async fn within<T>(
    work: impl std::future::Future<Output = T>,
    time: &dyn angzarr_ports::Time,
    deadline: std::time::Duration,
) -> Option<T> {
    let mut work = std::pin::pin!(work);
    let mut timer = time.sleep(deadline);
    std::future::poll_fn(move |cx| {
        if let std::task::Poll::Ready(out) = work.as_mut().poll(cx) {
            return std::task::Poll::Ready(Some(out));
        }
        timer.as_mut().poll(cx).map(|()| None)
    })
    .await
}
