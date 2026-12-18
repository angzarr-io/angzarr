//! A process manager's step through the kernel (angzarr-project's
//! `docs/design/process-managers.md`; decisions 14.118, 14.136 and 14.168):
//! an event handler with its own state and its own stream, which decides
//! through the aggregate pipeline. For each event of a source stream past
//! its position, the kernel finds the instance the trigger's correlation
//! names, in the trigger's edition, which must be forked there (decision
//! 14.152); loads it (its newest valid snapshot and the events after it);
//! skips an event that may not start one when there is none
//! (`ANGZARR_REASON_PM_NO_INSTANCE`, logged and counted, never
//! dead-lettered); wraps the rest, with no business logic, as the
//! always-accepted fact `RecordTrigger`, recorded through
//! `CommandHandlerService.Record` on the instance's stream and never
//! stored; checks the accepted answer (its rules version, each event one
//! of its own, each output one it sends naming a page of the trigger);
//! stamps every event with the trigger as its cause and its outputs as a
//! policy's; writes its events, its position past the trigger and its
//! outputs in the outbox in one write, conditional on the head it loaded
//! and the position it read, a lost race re-run on the new head; then
//! sends each output as a step of its own and clears its entry once the
//! step is done. A refusal of a command it sent is wrapped the same way,
//! as `RecordRefusal`.

use angzarr_ports::OutboxEntry;
use angzarr_proto::v1::{fact_page, EventMeta, FactPage, Produced, ReferenceBook, Snapshot};
use angzarr_router::EventMetaExt;

use super::*;
use crate::error::cover_text;
use crate::payload::type_name;
use crate::policy::{
    answered, by_cause, cause_not_in_book, check_outputs, check_refusal_outputs, cover_in, page_of,
    refusal_answered, Order, OutputBody,
};
use crate::registry::ProcessManagerEntry;
use crate::store::Stepped;
use angzarr_proto::v1::reason_args as args;
use angzarr_proto::v1::AngzarrReason;

/// What a process manager's answer to one book came to once checked: its
/// events, stamped for its instance's stream from `head` on, its outputs,
/// addressed and stamped, and its state with the events folded in, as the
/// snapshot at the last of them (snapshots.md §2: one mechanism for an
/// aggregate's stream and an instance's, decision 14.166).
struct Managed {
    pages: Vec<EventPage>,
    orders: Vec<Order>,
    snapshot: Option<Snapshot>,
}

impl Run<'_> {
    /// Send each output a process manager left in the outbox (its write
    /// landed, its send did not: a crash, or a failure run again), as its
    /// step sends one, handed its trigger upcast as the step was (decision
    /// 14.39: the event, or its split's parts), its entry cleared once done
    /// (decision 14.118); the first failure, but a store failure wins over
    /// a step's own, whatever failed before it (owner's ruling,
    /// 2026-12-12). An entry whose trigger is no longer read is left; one
    /// whose trigger does not upcast is left too, its failure answered, as
    /// a step's on that trigger is. One whose
    /// bytes do not decode is dead-lettered and cleared, never relayed
    /// ([`Run::undecodable`]).
    pub(super) async fn relay_owed<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
    ) -> Result<(), Failed> {
        let registry = self.registry;
        let mut failed = None;
        for manager in registry.all_managers() {
            if let Err(error) = self
                .relay_owed_of(port, OutboxOwner::Manager(manager))
                .await
            {
                failed = Some(keep_failure(failed, error));
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// [`Run::relay_owed`] for `owner` alone: a process manager, the
    /// registry's or a bus's, or a policy a bus serves.
    ///
    /// Each target's entries are sent in their order, and one left owed
    /// holds the target's later ones unsent ([`Run::relay_entries`]); the
    /// runtime's memory learns whether `owner` still owes any
    /// ([`RuntimeMemory::owes`]).
    pub(super) async fn relay_owed_of<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        owner: OutboxOwner<'_>,
    ) -> Result<(), Failed> {
        let since = self.memory.owed_mark(owner.name());
        let relayed = self.relay_each_owed(port, owner).await;
        let still = self.owed_to.iter().any(|(name, _)| name == owner.name());
        match still || relayed.is_err() {
            true => self.memory.owe(owner),
            false => self.memory.paid(owner.name(), since),
        }
        relayed
    }

    /// What `owner`, a policy or a process manager a bus serves, left
    /// owed, sent before its step sends anything of its own, when the
    /// runtime's memory says it owes any ([`RuntimeMemory::owes`]): an
    /// output owed to a target is resent at the owner's next step, and
    /// holds that step's outputs to the same target behind it.
    pub(super) async fn relay_owed_first<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        owner: OutboxOwner<'_>,
    ) -> Result<(), Failed> {
        match self.memory.owes(owner.name()) {
            true => self.relay_owed_of(port, owner).await,
            false => Ok(()),
        }
    }

    async fn relay_each_owed<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        owner: OutboxOwner<'_>,
    ) -> Result<(), Failed> {
        let store = |e| (Vec::new(), StepError::Kernel(KernelError::Store(e)));
        let mut failed = None;
        for entry in port.owed(owner.name()).await.map_err(store)? {
            let order = match Order::unpacked(&entry.message) {
                Ok(Some(order)) => order,
                Ok(None) => continue,
                Err(undecodable) => {
                    let cleared = self.undecodable(port, owner, &entry, undecodable).await;
                    if let Err(e) = cleared {
                        failed = Some(keep_failure(failed, store(e)));
                    }
                    continue;
                }
            };
            let source = order.trigger().stream.clone().unwrap_or_default();
            let at = order.trigger().sequence.unwrap_or_default().sequence;
            let slice = port.read_one(&source, at).await.map_err(store)?;
            let Some(page) = slice.pages.into_iter().next() else {
                continue;
            };
            let parts = match self.parts(&source, &page, &[]).await {
                Ok(parts) => parts,
                Err(error) => {
                    failed = Some(keep_failure(failed, error));
                    continue;
                }
            };
            let book = EventBook {
                cover: Some(source),
                pages: parts,
                ..EventBook::default()
            };
            let entries = std::slice::from_ref(&entry);
            let relayed = self.relay_entries(port, owner, &book, vec![order], entries, &[]);
            if let Err(error) = relayed.await {
                failed = Some(keep_failure(failed, error));
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// `owner`'s outbox `entry`, whose bytes do not decode (`undecodable`,
    /// the router's ANGZARR_REASON_PAYLOAD_UNDECODABLE): never relayed and
    /// never retried (decision 14.160). It is dead-lettered as
    /// `undecodable` (its message as held, its trigger as its origin,
    /// `owner` its producer), alerted, and cleared in the write that keeps
    /// the letter, placed on its origin's stream at the entry's id (the
    /// no-origin place for an entry kept with no trigger). `owner`'s position is
    /// untouched: it moved past the trigger when the entry was written.
    async fn undecodable<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        owner: OutboxOwner<'_>,
        entry: &OutboxEntry,
        undecodable: angzarr_router::error::CodedError,
    ) -> Result<(), StoreError> {
        let payload = Payload::Undecodable(angzarr_proto::v1::UndecodablePayload {
            payload: Some(entry.message.clone()),
            origin: Some(entry.trigger.clone()),
            component: owner.name().to_string(),
        });
        let error = KernelError::Router(undecodable);
        dead_letter::write(
            self.letters,
            payload,
            owner.component(),
            Cause::Kernel(&error),
        );
        let at = placed_at(&entry.trigger);
        port.clear_entry(owner.name(), &entry.id, (at, None), false)
            .await
            .map(drop)
    }

    /// `manager`'s step on one stored event of `source` (`parts`, upcast),
    /// then the dead letters it raised kept, placed at the trigger: a store
    /// failure keeping them is the step's answer over its own failure
    /// ([`keep_failure`]), a lost letter never hidden behind the failure it
    /// records.
    pub(super) async fn run_manager<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        manager: &ProcessManagerEntry,
        source: &Cover,
        (held, parts): (u64, &[EventPage]),
        path: &[Step],
    ) -> Result<(), Failed> {
        let ran = self
            .manage(port, manager, source, (held, parts), path)
            .await;
        let at = parts.first().map_or(0, EventPage::plain_sequence);
        let kept = port.write_letters(Some((source, at))).await;
        match kept {
            Ok(()) => ran,
            Err(e) => {
                let unkept = (path.to_vec(), StepError::Kernel(KernelError::Store(e)));
                Err(keep_failure(ran.err(), unkept))
            }
        }
    }

    /// [`Run::run_manager`]'s step itself, run again on the instance's new
    /// head while its write loses the race to another write of the
    /// instance's stream, up to the race re-run cap. A write another
    /// instance of the kernel covered (it moved the position past the
    /// trigger) is the step done, with nothing of its own sent.
    async fn manage<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        manager: &ProcessManagerEntry,
        source: &Cover,
        (held, parts): (u64, &[EventPage]),
        path: &[Step],
    ) -> Result<(), Failed> {
        let Some(trigger) = parts.first() else {
            return Ok(());
        };
        let position = [Advance {
            handler: &manager.name,
            stream: source,
            held,
            next: trigger.plain_sequence() + 1,
        }];
        self.manage_at(port, manager, (source, parts), &position, path)
            .await
    }

    /// [`Run::manage`]'s step on `parts` of `source`, `position` written
    /// as it says: the process manager's mark past the trigger, or none
    /// for a replay of a trigger its position is already past
    /// (docs/design/dlq-admin.md §4).
    pub(super) async fn manage_at<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        manager: &ProcessManagerEntry,
        (source, parts): (&Cover, &[EventPage]),
        position: &[Advance<'_>],
        path: &[Step],
    ) -> Result<(), Failed> {
        let failed = |error| (path.to_vec(), error);
        let store = |e| failed(StepError::Kernel(KernelError::Store(e)));
        let Some(trigger) = parts.first() else {
            return Ok(());
        };
        let book = EventBook {
            cover: Some(source.clone()),
            pages: parts.to_vec(),
            ..EventBook::default()
        };
        let mut races = 1;
        loop {
            let Some(instance) = instance_of(manager, source, trigger) else {
                no_instance(manager, source, trigger, self.metrics);
                return port.write_positions(position).await.map_err(store);
            };
            let loaded = instance_history(port, manager, &instance).await;
            let (history, head) = loaded.map_err(|e| failed(StepError::Kernel(e)))?;
            if !history.forked_in(&instance) {
                return Err(failed(StepError::Kernel(not_forked(&instance))));
            }
            if !started(&history) && !manager.starts(event_type(trigger)) {
                no_instance(manager, &instance, trigger, self.metrics);
                return port.write_positions(position).await.map_err(store);
            }
            let since = history.snapshot.as_ref().map(Snapshot::plain_sequence);
            let recorded_at = self.recorded_at(&history);
            let request = cpb::RecordRequest {
                fact: Some(wrapped_trigger(manager, &instance, &book)),
                history: Some(instance_book(&instance, history, head)),
                recorded_at: Some(recorded_at),
            };
            let request = &request;
            let react = move || manager.handler.record(request);
            let reacted = self.reacted(port, react, (&book, manager.component()), position);
            let managed = reacted.await.map_err(failed)?;
            let at = (&instance, head, recorded_at);
            let checked = self.checked(manager, (&book, trigger), at, managed, None);
            let managed = match checked.and_then(|managed| self.routable(managed)) {
                Ok(managed) => managed,
                Err(error) => {
                    self.manager_bug(manager, &book, &error);
                    self.past_bug(port, position).await.map_err(failed)?;
                    return Err(failed(StepError::Kernel(error)));
                }
            };
            let entries: Vec<OutboxEntry> = (managed.orders.iter())
                .map(|order| entry(&manager.name, order))
                .collect();
            let wrote = port
                .write_managed(
                    &manager.name,
                    (&instance, head, &managed.pages),
                    position.first(),
                    (&entries, &[]),
                )
                .await;
            match wrote {
                Ok(Stepped::Landed) => {
                    let snapshot = managed.snapshot.clone();
                    write_snapshot(port, &instance, snapshot, since, self.snapshots).await;
                }
                // Another instance did the step: none of this one's relayed.
                Ok(Stepped::Covered) => return Ok(()),
                Err(e)
                    if matches!(e.first(), StoreError::Conflict { .. })
                        && races < self.retry.max_race_runs.get() =>
                {
                    self.time.backoff(&self.retry.backoff, races - 1).await;
                    races += 1;
                    continue;
                }
                Err(e) => return Err(store(e)),
            }
            if !managed.pages.is_empty() {
                self.record(instance.clone(), head, managed.pages);
            }
            return self
                .relay_entries(
                    port,
                    OutboxOwner::Manager(manager),
                    &book,
                    managed.orders,
                    &entries,
                    path,
                )
                .await;
        }
    }

    /// `response`, `manager`'s accepted answer to the fact wrapping
    /// `book`, checked and stamped: its rules version the registered one
    /// (decision 14.146), each event one of its own
    /// (`ANGZARR_REASON_UNDECLARED_EVENT`), each output one it sends, to
    /// the aggregate whose declaration takes its type, and naming a page of
    /// the book (`ANGZARR_REASON_CAUSE_NOT_IN_BOOK`). Each event is stamped
    /// for `instance` from `head` on, recorded at `recorded_at`
    /// ([`Run::recorded_at`]), caused by `trigger`, the page of the book
    /// the one Record's trigger is (decision 14.168): produced provenance
    /// naming it, the process manager and its depth + 1, its correlation
    /// (decision 14.136); each output as a policy's ([`answered`]), or,
    /// answering the refusal of the command `refused`, as a policy's
    /// refusal callback's, its id from the refused command's
    /// ([`refusal_answered`]; decision 14.145). An answer accepting
    /// nothing is an answer of no events and no outputs.
    fn checked(
        &self,
        manager: &ProcessManagerEntry,
        (book, trigger): (&EventBook, &EventPage),
        (instance, head, recorded_at): (&Cover, u64, prost_types::Timestamp),
        response: cpb::RecordResponse,
        refused: Option<&angzarr_proto::v1::Uuid>,
    ) -> Result<Managed, KernelError> {
        let accepted = response.accepted.unwrap_or_default();
        // One declaring no state is never snapshotted (decision 14.170).
        let state = accepted.state.filter(|_| manager.snapshotted());
        if response.rules_version != manager.rules_version {
            return Err(KernelError::RulesVersionMismatch {
                stream: Box::new(instance.clone()),
                registered: manager.rules_version.clone(),
                reported: response.rules_version,
            });
        }
        let source = book.cover.clone().unwrap_or_default();
        let meta = caused_meta(manager, &source, trigger, recorded_at);
        let mut pages = Vec::with_capacity(accepted.events.len());
        for (sequence, event) in (head..).zip(accepted.events) {
            manager
                .owns(event_type(trigger), &event)
                .map_err(KernelError::Router)?;
            pages.push(EventPage {
                body: Some(angzarr_proto::v1::event_page::Body::Event(event)),
                meta: Some(meta.clone()),
                sequence: Some(Sequence::at(sequence)),
            });
        }
        let mut orders = Vec::new();
        for (page, outputs) in
            by_cause(&manager.name, book, accepted.outputs).map_err(KernelError::Router)?
        {
            let addressed = self
                .addressed(manager, &source, outputs, refused.is_some())
                .map_err(KernelError::Router)?;
            let trigger = EventRef {
                stream: Some(source.clone()),
                sequence: page.sequence,
            };
            let meta = page.meta.clone().unwrap_or_default();
            orders.extend(match refused {
                Some(refused) => {
                    refusal_answered(&manager.name, refused, (&trigger, &meta), addressed)
                }
                None => answered(&manager.name, &trigger, &meta, addressed),
            });
        }
        let snapshot = match (pages.last(), state) {
            (Some(last), Some(state)) => Some(Snapshot {
                sequence: last.sequence,
                state: Some(state),
                rules_version: manager.rules_version.clone(),
            }),
            _ => None,
        };
        Ok(Managed {
            pages,
            orders,
            snapshot,
        })
    }

    /// `outputs`, `manager`'s for one page of `source`, checked and
    /// addressed: a trigger's as a policy's React outputs are, each to the
    /// aggregate whose declaration takes its type ([`check_outputs`]); its
    /// refusal callback's (`refusal`) as a policy's refusal callback's, a
    /// compensation to the trigger's own stream allowed
    /// ([`check_refusal_outputs`]; decision 14.140).
    fn addressed(
        &self,
        manager: &ProcessManagerEntry,
        source: &Cover,
        outputs: Vec<cpb::Output>,
        refusal: bool,
    ) -> Result<Vec<(Cover, OutputBody)>, angzarr_router::error::CodedError> {
        if refusal {
            let catalog = self.registry.catalog();
            return check_refusal_outputs(manager.declared(""), catalog, source, outputs);
        }
        let mut addressed = Vec::with_capacity(outputs.len());
        for output in outputs {
            let destination = self.destination(&output);
            let checked = check_outputs(manager.declared(&destination), source, vec![output]);
            addressed.extend(checked?);
        }
        Ok(addressed)
    }

    /// The aggregate whose declaration takes `output`'s type, as a command
    /// or a fact; none when no aggregate here declares it (the order is
    /// then refused as malformed at the step, [`Run::routable`]).
    fn destination(&self, output: &cpb::Output) -> String {
        let payload = match &output.body {
            Some(cpb::output::Body::Command(any) | cpb::output::Body::Fact(any)) => any,
            None => return String::new(),
        };
        let name = super::super::payload::type_name(&payload.type_url);
        self.registry.catalog().taker(name).unwrap_or_default()
    }

    /// `managed`, when each of its orders is one the kernel would take as
    /// any input ([`Order::check`]): checked at the step, before its outbox
    /// write, as a policy's answer is ([`Run::orders`]); else the first
    /// order's malformation, the process manager's bug (one for an
    /// aggregate the kernel cannot route among them).
    fn routable(&self, managed: Managed) -> Result<Managed, KernelError> {
        let catalog = self.registry.catalog();
        let malformed = (managed.orders.iter()).find_map(|order| order.check(catalog).err());
        match malformed {
            None => Ok(managed),
            Some(malformed) => Err(KernelError::Malformed(malformed)),
        }
    }

    /// Dead-letter `book`, handed to `manager`, whose answer is its bug
    /// `error`.
    fn manager_bug(&self, manager: &ProcessManagerEntry, book: &EventBook, error: &KernelError) {
        dead_letter::write(
            self.letters,
            Payload::RejectedEvents(book.clone()),
            manager.component(),
            Cause::Kernel(error),
        );
    }

    /// Send `orders`, `owner`'s outputs for `book`, each its outbox entry
    /// of `entries`, each a step of its own whatever came of those before
    /// it, each entry cleared once its step is done, with the dead letters
    /// the step raised ([`StorePort::clear_entry`]). Of the failures, a
    /// store failure whatever failed before it, else the first
    /// ([`keep_failure`]).
    ///
    /// The outputs are dispatched in order and commit independently, each
    /// holding only its own target: one its step leaves owed is logged
    /// ([`crate::log::output_owed`]) and holds the owner's later outputs
    /// to that target unsent, owed behind it, in this run, while its
    /// outputs to other targets go on. An owner that needs commit order
    /// across targets chains its outputs ([`crate::Policy`],
    /// [`crate::ProcessManager`]).
    pub(super) async fn relay_entries<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        owner: OutboxOwner<'_>,
        book: &EventBook,
        orders: Vec<Order>,
        entries: &[OutboxEntry],
        path: &[Step],
    ) -> Result<(), Failed> {
        let mut failed = None;
        for (order, entry) in orders.into_iter().zip(entries) {
            if self.owes_to(owner, order.cover()) {
                // Owed behind an earlier output to its target: unsent.
                crate::log::output_owed(owner.name(), order.cover(), None);
                self.memory.owe(owner);
                continue;
            }
            let mut path = path.to_vec();
            path.push(Step {
                stream: order.cover().clone(),
                cause: order.trigger().clone(),
            });
            let sent = Box::pin(self.send_owed(port, owner, (book, &order, entry)));
            let (done, error, clearing) = sent.await;
            if done {
                let at = placed_at(order.trigger());
                let park = match clearing.parks {
                    true => self.parked_after(owner.name(), at),
                    false => None,
                };
                let claim = clearing.claims;
                let cleared = port.clear_entry(owner.name(), &entry.id, (at, park), claim);
                match (cleared.await, park) {
                    (Ok(parked), Some(_)) => self.alert_halt((owner.name(), parked)),
                    (Ok(_), None) => {}
                    (Err(e), _) => {
                        let store = StepError::Kernel(KernelError::Store(e));
                        failed = Some(keep_failure(failed, (path.clone(), store)));
                    }
                }
            }
            if let (false, Some(error)) = (done, &error) {
                crate::log::output_owed(owner.name(), order.cover(), Some(error));
                self.owed_to
                    .push((owner.name().to_string(), order.cover().clone()));
                self.memory.owe(owner);
            }
            if let Some(error) = error {
                failed = Some(keep_failure(failed, (path, error)));
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Whether an output of `owner`'s to `target` was left owed in this
    /// run.
    fn owes_to(&self, owner: OutboxOwner<'_>, target: &Cover) -> bool {
        (self.owed_to.iter()).any(|(name, owed)| name == owner.name() && owed == target)
    }

    /// `order`'s step, `owner`'s output for `book` (its outbox `entry`),
    /// and what came of it ([`Run::sent`]): whether its entry is done
    /// (landed, settled by its dead letter, a handler's bug dead-lettered,
    /// a failure given up at its cap, a typed refusal its owner's refusal
    /// callback answered, or an output its destination rejects as the
    /// owner's own, its trigger dead-lettered as `owner`'s bug: the
    /// position already past it in the outbox write, whatever the failure
    /// setting says, process-managers.md §6), its failure, and whether the
    /// failure is the owner's own bug found after its outbox write, which
    /// parks the trigger's stream as its setting says ([`Run::parked_after`];
    /// decision 14.168). A fact not recorded and a failure the kernel would run
    /// again leave the entry pending; so does a policy's refused command, whose entry
    /// its refusal callback's answer replaces ([`Run::translated`]).
    async fn send_owed<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        owner: OutboxOwner<'_>,
        (book, order, entry): (&EventBook, &Order, &OutboxEntry),
    ) -> (bool, Option<StepError>, Clearing) {
        let logged = (
            self.letters as &dyn DeadLetterLog,
            book,
            owner.component().kind,
        );
        let checked = match order.check_logged(self.registry.catalog(), logged) {
            Ok(checked) => checked,
            Err(m) => {
                return (
                    true,
                    Some(StepError::Kernel(KernelError::Malformed(m))),
                    Clearing::DONE,
                )
            }
        };
        let sender = (owner.component(), book);
        let (rejected, delivered) = match self.sent(port, sender, checked, &[]).await {
            Ok(Some(Unlanded::SendersBug(error))) => {
                let parks = Clearing {
                    parks: true,
                    ..Clearing::DONE
                };
                return (true, Some(error), parks);
            }
            Ok(unlanded) => {
                let (done, error) = unlanded.map_or((true, None), Unlanded::entry);
                return (done, error, Clearing::DONE);
            }
            Err(refused) => refused,
        };
        let refused = (&rejected, &delivered);
        match owner {
            OutboxOwner::Policy(policy) => {
                let translated = self.translated(port, policy, book, entry, refused);
                (false, Box::pin(translated).await, Clearing::DONE)
            }
            OutboxOwner::Manager(manager) => {
                let (rejected, delivered) = refused;
                let refused = (rejected.refusal_object(), delivered);
                let claim = Some(&entry.id);
                Box::pin(self.refused_managed(port, manager, (book, claim), refused)).await
            }
        }
    }
}

/// How a relayed output's outbox entry is cleared once its step is done
/// ([`StorePort::clear_entry`]).
#[derive(Clone, Copy)]
pub(super) struct Clearing {
    /// The step's letter parks its trigger's stream as the sender's
    /// failure setting says ([`Run::parked_after`]).
    pub(super) parks: bool,
    /// The clear is conditional on the entry still pending: the write
    /// records a refusal, which is handled once (decision 14.168).
    pub(super) claims: bool,
}

impl Clearing {
    /// Cleared outright, parking nothing.
    pub(super) const DONE: Clearing = Clearing {
        parks: false,
        claims: false,
    };
}

impl Run<'_> {
    /// `delivered`, a command `manager` sent for `book`, refused with
    /// `refusal` (the target's typed refusal, packed), recorded as the
    /// fact `RecordRefusal` (decisions 14.136 and 14.168): the
    /// refused command with its instance's stream set (the one its
    /// correlation, its trigger's, roots: process-managers.md §3), the
    /// instance's history as loaded now with its head (`next_sequence`,
    /// where its events are stored from, as a trigger's is) and the time,
    /// its answer checked and stamped as a trigger's ([`Run::checked`]),
    /// its events caused by the event that caused the refused command, its
    /// outputs' ids the refused command's (decision 14.145); its events and
    /// outputs in one write, run again on the new head while it loses the
    /// race, then its outputs sent. A retryable failure is run again first
    /// ([`Run::retrying`]). Its failure, an answer failing its checks
    /// included, is its bug: the refused command dead-lettered
    /// rejected_refusal, its instance named (decision 14.151), with its
    /// retries when it was retried to the cap. A relayed refusal `claim`s
    /// the refused command's outbox entry (decision 14.168,
    /// event-receivers.md §4): the write recording it clears the entry, on
    /// condition that it is still pending, so a refusal another relay
    /// handled first records nothing; a replay's claims none. What came of
    /// it: whether the refused command's entry is still to clear (a store's
    /// failure leaves it pending; a claim cleared it), its failure, and how
    /// the entry is cleared ([`Clearing`]): a failure that is its own bug
    /// parks the trigger's stream as its failure setting says
    /// ([`Run::parked_after`]), claiming the entry.
    pub(super) async fn refused_managed<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        manager: &ProcessManagerEntry,
        (book, claim): (&EventBook, Option<&angzarr_ports::Uuid>),
        (refusal, delivered): (&crate::Any, &Identified),
    ) -> (bool, Option<StepError>, Clearing) {
        let store = |e| {
            let error = Some(StepError::Kernel(KernelError::Store(e)));
            (false, error, Clearing::DONE)
        };
        let trigger = delivered.causation().cloned().unwrap_or_default();
        let source = trigger.stream.clone().unwrap_or_default();
        // Its correlation is its trigger's, as every output's is
        // (process-managers.md §2): the instance's root (§3).
        let instance = cover_in(&manager.aggregate, &source, delivered.correlation_id());
        let refused = angzarr_router::pb::RefusedCommand {
            trigger: Some(book.clone()),
            command: delivered.to_command(),
            refusal: Some(refusal.clone()),
            instance: Some(instance.clone()),
        };
        let mut races = 1;
        loop {
            let (history, head) = match instance_history(port, manager, &instance).await {
                Ok(loaded) => loaded,
                Err(e) => return (false, Some(StepError::Kernel(e)), Clearing::DONE),
            };
            let since = history.snapshot.as_ref().map(Snapshot::plain_sequence);
            let recorded_at = self.recorded_at(&history);
            let request = cpb::RecordRequest {
                fact: Some(wrapped_refusal(manager, &instance, &refused, delivered)),
                history: Some(instance_book(&instance, history, head)),
                recorded_at: Some(recorded_at),
            };
            let call = || manager.handler.record(&request);
            let (answered, retries) = self.retrying(call).await;
            let answered = answered.map_err(KernelError::Router);
            let checked = answered.and_then(|response| {
                let refused_id = Some(delivered.command_id());
                let at = (&instance, head, recorded_at);
                let cause = refusal_cause(manager, book, &trigger)?;
                self.checked(manager, (book, cause), at, response, refused_id)
            });
            let checked = checked.and_then(|managed| self.routable(managed));
            let managed = match checked {
                Ok(managed) => managed,
                Err(error) => {
                    let bug = self.refusal_bug(manager.component(), refused, error, retries);
                    let claims = Clearing {
                        parks: true,
                        claims: claim.is_some(),
                    };
                    return (true, Some(bug), claims);
                }
            };
            let entries: Vec<OutboxEntry> = (managed.orders.iter())
                .map(|order| entry(&manager.name, order))
                .collect();
            let events = (&instance, head, managed.pages.as_slice());
            let claimed = claim.map_or(&[][..], std::slice::from_ref);
            match port
                .write_managed(&manager.name, events, None, (&entries, claimed))
                .await
            {
                Ok(Stepped::Landed) => {
                    let snapshot = managed.snapshot.clone();
                    write_snapshot(port, &instance, snapshot, since, self.snapshots).await;
                }
                Ok(Stepped::Covered) => {}
                Err(e)
                    if matches!(e.first(), StoreError::Conflict { .. })
                        && races < self.retry.max_race_runs.get() =>
                {
                    self.time.backoff(&self.retry.backoff, races - 1).await;
                    races += 1;
                    continue;
                }
                // Another relay recorded this refusal first.
                Err(e) if matches!(e.first(), StoreError::NotPending { .. }) => {
                    return (false, None, Clearing::DONE)
                }
                Err(e) => return store(e),
            }
            if !managed.pages.is_empty() {
                self.record(instance.clone(), head, managed.pages);
            }
            let relayed = self
                .relay_entries(
                    port,
                    OutboxOwner::Manager(manager),
                    book,
                    managed.orders,
                    &entries,
                    &[],
                )
                .await;
            let error = relayed.err().map(|(_, error)| error);
            return (claim.is_none(), error, Clearing::DONE);
        }
    }

    /// The instant a process manager's step on an instance whose stream
    /// reads `history` is told and stamps its events at: the later of the
    /// run's instant and the stream's last `recorded_at`, as an aggregate's
    /// are ([`crate::not_before`]), so the stream's `recorded_at` never
    /// goes backwards (identity-and-streams.md §5.4).
    fn recorded_at(&self, history: &History) -> prost_types::Timestamp {
        crate::not_before(history.last_recorded_at.as_ref(), self.sampled.now)
    }
}

/// Where the letters of a step `trigger` set off are placed: its stream
/// and sequence.
pub(super) fn placed_at(trigger: &EventRef) -> Option<(&Cover, u64)> {
    (trigger.stream.as_ref()).map(|stream| (stream, trigger.sequence.unwrap_or_default().sequence))
}

/// The instance `trigger` of `source` belongs to: `manager`'s aggregate,
/// in the trigger's edition, rooted at its correlation (process-managers.md
/// §3). None for a trigger with no well-formed correlation, which no
/// instance can be keyed by.
fn instance_of(
    manager: &ProcessManagerEntry,
    source: &Cover,
    trigger: &EventPage,
) -> Option<Cover> {
    let correlation = trigger.meta.as_ref()?.correlation_id.as_ref()?;
    correlation
        .is_well_formed()
        .then(|| cover_in(&manager.aggregate, source, correlation))
}

/// `manager`'s instance stream as its step loads it: the newest snapshot
/// its registration takes (snapshots.md §3: its state type and rules
/// version), then the events after it, as an aggregate's stream is loaded
/// ([`read_history`]; decision 14.166; none read for one declaring no
/// state, decision 14.170), and the stream's head.
async fn instance_history<S: Store>(
    port: &mut StorePort<'_, S>,
    manager: &ProcessManagerEntry,
    instance: &Cover,
) -> Result<(History, u64), KernelError> {
    let usable = |snapshot: &_| manager.snapshot_usable(snapshot);
    read_history(port, instance, manager.snapshotted(), usable).await
}

/// Whether `history`, an instance's, has started: a snapshot, or an event
/// of its own.
fn started(history: &History) -> bool {
    history.snapshot.is_some()
        || (history.pages.iter()).any(|page| angzarr_router::page_event(page).is_some())
}

/// Why `manager` may not be handed `trigger` of `source` now, under its
/// start rule (process-managers.md §4): no instance for its correlation
/// and a type it does not start on is `ANGZARR_REASON_PM_NO_INSTANCE`,
/// naming the stream and the trigger's type. What a resequenced replay
/// validates before it runs (decision 14.168, event-receivers.md §4.1);
/// none when it may.
pub(super) async fn start_refused<S: Store>(
    port: &mut StorePort<'_, S>,
    manager: &ProcessManagerEntry,
    source: &Cover,
    trigger: &EventPage,
) -> Result<Option<Report>, KernelError> {
    let refused = |stream: &Cover| {
        let type_url = angzarr_router::page_event(trigger).map_or("", |event| &event.type_url);
        Report::new(AngzarrReason::PmNoInstance.as_str_name().to_string())
            .arg(args::STREAM, cover_text(stream).as_str())
            .arg(args::TYPE_URL, type_url)
    };
    let Some(instance) = instance_of(manager, source, trigger) else {
        return Ok(Some(refused(source)));
    };
    let (history, _) = instance_history(port, manager, &instance).await?;
    let may = started(&history) || manager.starts(event_type(trigger));
    Ok((!may).then(|| refused(&instance)))
}

/// `history` of `instance`, at `head`, as a process manager is handed it:
/// the snapshot it offers, then the events after it.
fn instance_book(instance: &Cover, history: History, head: u64) -> EventBook {
    EventBook {
        cover: Some(instance.clone()),
        snapshot: history.snapshot,
        pages: history.pages,
        next_sequence: Some(Sequence::at(head)),
    }
}

/// The step for an instance not forked in the trigger's edition, refused
/// before business code, FAILED_PRECONDITION
/// `ANGZARR_REASON_EDITION_NOT_FORKED` naming the instance's stream and
/// the edition (decision 14.152): nothing is appended or sent, and the
/// position holds.
fn not_forked(instance: &Cover) -> KernelError {
    KernelError::Router(route::spec_coded(
        AngzarrReason::EditionNotForked,
        [
            (args::STREAM.to_string(), cover_text(instance)),
            (
                args::EDITION.to_string(),
                instance.edition.clone().unwrap_or_default(),
            ),
        ],
    ))
}

/// `trigger`'s event's full type name, as upcast.
fn event_type(trigger: &EventPage) -> &str {
    angzarr_router::page_event(trigger).map_or("", |event| type_name(&event.type_url))
}

/// `trigger` of `stream`, skipped by `manager` for want of an instance it
/// may not start: logged at debug and counted, never dead-lettered (the
/// owner's ruling Q2, 2026-12-09).
fn no_instance(
    manager: &ProcessManagerEntry,
    stream: &Cover,
    trigger: &EventPage,
    metrics: &dyn Metrics,
) {
    let event_type = event_type(trigger);
    log::pm_no_instance(&manager.name, stream, event_type);
    metrics.pm_skipped(&manager.name, event_type);
}

/// The meta of an event `manager` answered, caused by `cause`, a page of
/// `source`, recorded at `recorded_at` under the registered rules version:
/// angzarr-router's one builder of it ([`crate::PageContext::caused_meta`]:
/// produced provenance naming that page, the process manager and the
/// page's depth + 1, the page's correlation; decision 14.136), the meta the
/// router folds the event with while deciding.
fn caused_meta(
    manager: &ProcessManagerEntry,
    source: &Cover,
    cause: &EventPage,
    recorded_at: prost_types::Timestamp,
) -> EventMeta {
    crate::PageContext::of(Some(source), cause).caused_meta(
        &manager.name,
        Some(recorded_at),
        &manager.rules_version,
    )
}

/// `book`, one stored event of a source stream (every part of it, upcast),
/// wrapped as the fact `manager` records on `instance` (decision 14.168;
/// process-managers.md §1): `RecordTrigger`, produced by the trigger (its
/// first part, the stored event), the process manager and the trigger's
/// depth + 1, under the trigger's correlation, its fact_id the trigger's
/// reaction id with no index ([`angzarr_proto::ids::trigger_fact_id`]).
/// Never stored: no id of it is a deduplication key.
fn wrapped_trigger(
    manager: &ProcessManagerEntry,
    instance: &Cover,
    book: &EventBook,
) -> ReferenceBook {
    let fact = crate::payload::pack(&cpb::RecordTrigger {
        trigger: Some(book.clone()),
    });
    let trigger = book.pages.first().cloned().unwrap_or_default();
    let cause = EventRef {
        stream: book.cover.clone(),
        sequence: trigger.sequence,
    };
    let fact_id = angzarr_proto::ids::trigger_fact_id(&cause, &manager.name).ok();
    let meta = trigger.meta.unwrap_or_default();
    let produced = Produced {
        causation: Some(cause),
        component: manager.name.clone(),
        depth: meta.depth() + 1,
    };
    wrapped_fact(instance, fact, produced, meta.correlation_id, fact_id)
}

/// `refused`, the refusal of `delivered`, a command `manager` sent,
/// wrapped as the fact it records on `instance` (decision 14.168):
/// `RecordRefusal`, produced as the refused command's own outputs are, by
/// its trigger, its fact_id the refused command's refusal id with no
/// index ([`angzarr_proto::ids::refusal_fact_id`]).
fn wrapped_refusal(
    manager: &ProcessManagerEntry,
    instance: &Cover,
    refused: &angzarr_router::pb::RefusedCommand,
    delivered: &Identified,
) -> ReferenceBook {
    let fact = crate::payload::pack(&cpb::RecordRefusal {
        refused: Some(refused.clone()),
    });
    let fact_id = angzarr_proto::ids::refusal_fact_id(delivered.command_id(), &manager.name).ok();
    let produced = Produced {
        causation: delivered.causation().cloned(),
        component: manager.name.clone(),
        depth: delivered.depth(),
    };
    let correlation = Some(delivered.correlation_id().clone());
    wrapped_fact(instance, fact, produced, correlation, fact_id)
}

/// `fact` as the one page a process manager records on `instance`,
/// `produced` by what it wraps, under `correlation`, with `fact_id`.
fn wrapped_fact(
    instance: &Cover,
    fact: crate::Any,
    produced: Produced,
    correlation: Option<angzarr_proto::v1::Uuid>,
    fact_id: Option<angzarr_proto::v1::Uuid>,
) -> ReferenceBook {
    ReferenceBook {
        cover: Some(instance.clone()),
        page: Some(FactPage {
            payload: Some(fact),
            provenance: Some(fact_page::Provenance::Produced(produced)),
            fact_id,
            correlation_id: correlation,
        }),
    }
}

/// The page of `book` that caused the refused command `trigger` names:
/// what a refusal's events are caused by. None of the book's pages is
/// `manager`'s bug, ANGZARR_REASON_CAUSE_NOT_IN_BOOK.
fn refusal_cause<'b>(
    manager: &ProcessManagerEntry,
    book: &'b EventBook,
    trigger: &EventRef,
) -> Result<&'b EventPage, KernelError> {
    page_of(book, trigger.sequence.as_ref())
        .map(|index| &book.pages[index])
        .ok_or_else(|| {
            KernelError::Router(cause_not_in_book(
                &manager.name,
                book,
                trigger.sequence.as_ref(),
            ))
        })
}

/// `order` as `origin`'s outbox entry: its id the receiver's dedup key,
/// its stamped book its message, in its trigger's edition.
pub(super) fn entry(origin: &str, order: &Order) -> OutboxEntry {
    let id = (order.id())
        .and_then(|id| id.to_bytes().ok())
        .unwrap_or_default();
    OutboxEntry {
        id: angzarr_ports::Uuid::from_bytes(id),
        origin: origin.to_string(),
        message: order.packed(),
        edition: order.cover().edition.clone(),
        trigger: order.trigger().clone(),
    }
}

#[cfg(test)]
#[path = "process_manager.test.rs"]
mod tests;
