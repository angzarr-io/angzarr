//! A bus's handlers through the kernel ([`super::super::bus`]): a served
//! projector's item, retried and dead-lettered as an inline projector's;
//! and a served policy's step through the transactional outbox, as the
//! distributed coordinator takes one (angzarr-project's
//! `docs/design/policies.md` §5): the stamped outputs written to the outbox
//! with the policy's position past the trigger in one write, then relayed
//! (each a step in its target), each cleared once its step is done. A
//! served process manager's step is an inline one's, its events, position
//! and outbox entries written in one write.

use angzarr_ports::{tombstone, Outbox, OutboxEntry};

use super::*;
use crate::policy::Order;
use crate::registry::ProcessManagerEntry;
use crate::store::{step_mark, step_write, Stepped};

impl<'k> Kernel<'k> {
    /// One policy a bus serves (`policy`, never one of the registry's) on
    /// one event of `source` (`page`, as stored): upcast, reacted to, its
    /// outputs checked and stamped ([`Run::orders`]) and written to the
    /// outbox with the policy's position past the event, in one write; then
    /// relayed, and what they wrote settled (the targets' inline policies
    /// and the inline projectors), as after [`Kernel::handle`]. A framework
    /// meta-event is never a trigger: its position is written alone. Every
    /// step's instant is `now`. Failed before the write, the position is
    /// where the failure left it (past the event when its bug is
    /// dead-lettered and the kernel moves past bugs); failed in the relay,
    /// the position is past the event and an entry not done stays pending
    /// ([`Kernel::relay_pending`]), and of its outputs' failures a store
    /// failure is answered whatever failed before it, else the first
    /// ([`keep_failure`]). A write another instance covered (it
    /// moved the position past the event: [`StoreError::covers_mark`]) is
    /// the step done, with nothing of its own written or relayed.
    pub(crate) async fn react_served<S: Store + Outbox>(
        &self,
        store: &S,
        policy: &PolicyEntry,
        (source, recorded): (&Cover, u64),
        page: &EventPage,
        now: prost_types::Timestamp,
    ) -> Result<Recorded, Failure<Infallible>> {
        let sampled = sampled(now);
        let letters = CallLetters::new(self.dead_letters, Some(sampled.now));
        let mut port = StorePort::new(store, &letters, self.publishing());
        let run = Run::new(self, &sampled, &letters);
        let marked = (source, recorded, page);
        let reacted = (self.react_outboxed(store, &mut port, run, policy, marked)).await;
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

    /// [`Kernel::react_served`] on `port`, in `run`, on `page` of `source`.
    async fn react_outboxed<S: Store + Outbox, P: Port>(
        &self,
        store: &S,
        port: &mut P,
        mut run: Run<'_>,
        policy: &PolicyEntry,
        (source, recorded, page): (&Cover, u64, &EventPage),
    ) -> Result<Recorded, Failure<Infallible>> {
        let next = page.plain_sequence() + 1;
        let position = [Advance {
            handler: policy.name(),
            stream: source,
            held: recorded,
            next,
        }];
        let store_failed = |e| Failure::Kernel(KernelError::Store(e));
        let marks = [position[0].mark().map_err(store_failed)?];
        if angzarr_router::page_event(page).is_none() || tombstone::is(page) {
            // Landed or covered, the step is done.
            step_mark(store, &position[0]).await.map_err(store_failed)?;
            return Ok(Recorded::default());
        }
        let book = (self.upcast_trigger(source, page).await).map_err(Failure::Kernel)?;
        let orders = (run.orders(port, policy, &book, &position).await)
            .map_err(|error| downstream((Vec::new(), error)))?;
        let entries: Vec<OutboxEntry> = (orders.iter())
            .map(|order| process_manager::entry(policy.name(), order))
            .collect();
        let write = Write {
            marks: &marks,
            outbox: &entries,
            ..Write::by(policy.name())
        };
        match step_write(store, write).await.map_err(store_failed)? {
            Stepped::Landed => {}
            // Another instance served the trigger (its outputs its own, in
            // the outbox): nothing of this step's is owed, and none of its
            // outputs is relayed.
            Stepped::Covered => return Ok(Recorded::default()),
        }
        let mut failed = None;
        for (order, entry) in orders.into_iter().zip(&entries) {
            if let Err(met) = run.relay(store, port, policy, &book, order, entry).await {
                failed = Some(keep_failure(failed, met));
            }
        }
        self.settled(run, port, failed.map_or(Ok(()), Err)).await
    }

    /// Relay every entry `policy` left pending in the outbox (written with
    /// its position, not yet delivered: a crash, or a step that failed and
    /// may be run again), each as [`Kernel::react_served`] relays one, its
    /// trigger upcast as the step's was, at `now`. An entry whose trigger
    /// does not upcast stays pending, unrelayed (upcasting.md §5: what
    /// needs the upcaster stays queued). Only a store failure is answered,
    /// the relay's reads', one inside a relayed step or one keeping its
    /// dead letters, whatever failed before it, and an upcaster that could
    /// not be reached ([`Self::settled_on_open`]); the entry stays pending
    /// unless the step gave up at the retry cap. A step's own failure is
    /// the kernel's, dead-lettered or left pending, and answered `Ok`.
    pub(crate) async fn relay_pending<S: Store + Outbox>(
        &self,
        store: &S,
        policy: &PolicyEntry,
        now: prost_types::Timestamp,
    ) -> Result<(), KernelError> {
        let pending = store.pending(usize::MAX).await?;
        let ours: Vec<OutboxEntry> = (pending.into_iter())
            .filter(|entry| entry.origin == policy.name())
            .collect();
        if ours.is_empty() {
            return Ok(());
        }
        let sampled = sampled(now);
        let letters = CallLetters::new(self.dead_letters, Some(sampled.now));
        let mut port = StorePort::new(store, &letters, self.publishing());
        let mut run = Run::new(self, &sampled, &letters);
        let mut failed = None;
        for entry in &ours {
            let Some(order) = Order::unpacked(&entry.message) else {
                continue;
            };
            let source = order.trigger().stream.clone().unwrap_or_default();
            let at = order.trigger().sequence.unwrap_or_default().sequence;
            let page = port.read_from(&source, at).await?.pages.into_iter().next();
            let Some(page) = page else {
                continue;
            };
            let book = match self.upcast_trigger(&source, &page).await {
                Ok(book) => book,
                Err(error) => {
                    failed = Some(keep_failure(failed, (Vec::new(), StepError::Kernel(error))));
                    continue;
                }
            };
            let relay = run.relay(store, &mut port, policy, &book, order, entry);
            if let Err(met) = relay.await {
                failed = Some(keep_failure(failed, met));
            }
        }
        let relayed = failed.map_or(Ok(()), Err);
        self.settled_on_open(run, &mut port, relayed).await
    }

    /// What opening a subscription answers of `relayed`, the owed work it
    /// relayed in `run`, once settled ([`Self::settled`]): a store failure,
    /// a relayed step's or one keeping the dead letters the steps raised,
    /// whatever failed before it (owner's rulings, 2026-12-12, "store wins
    /// everywhere"); and an upcaster that could not be reached, UNAVAILABLE
    /// `ANGZARR_REASON_UPCASTER_UNAVAILABLE`, what needed it left owed
    /// (upcasting.md §5), once the letters are kept. A step's own failure
    /// is the kernel's, dead-lettered or left owed, and answered `Ok`.
    async fn settled_on_open<P: Port>(
        &self,
        run: Run<'_>,
        port: &mut P,
        relayed: Result<(), Failed>,
    ) -> Result<(), KernelError> {
        let unreached = match self.settled(run, port, relayed).await {
            Err(Failure::Downstream {
                error: StepError::Kernel(error @ KernelError::Store(_)),
                ..
            }) => return Err(error),
            Err(Failure::Downstream {
                error:
                    StepError::Kernel(
                        error @ KernelError::Upcast {
                            error: crate::UpcastError::Unavailable { .. },
                            ..
                        },
                    ),
                ..
            }) => Some(error),
            _ => None,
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
        (self.registry.catalog())
            .upcast_pages(&source.aggregate, vec![page.clone()])
            .await
            .map(book)
            .map_err(|error| KernelError::Upcast {
                stream: source.clone(),
                error,
            })
    }

    /// Settle what `run`'s relayed steps wrote, run the inline projectors
    /// over it, and answer it, or the relay's failure.
    async fn settled<P: Port>(
        &self,
        mut run: Run<'_>,
        port: &mut P,
        relayed: Result<(), Failed>,
    ) -> Result<Recorded, Failure<Infallible>> {
        let letters = run.letters;
        let settled = match relayed {
            Ok(()) => run.settle(port).await,
            failed => failed,
        };
        let recorded = run.recorded;
        settled.map_err(downstream)?;
        match self
            .finish(Handled::Applied(recorded), port, letters, None)
            .await?
        {
            Handled::Applied(recorded) => Ok(recorded),
            Handled::Duplicate(..) => unreachable!("a relay answers what it recorded"),
        }
    }

    /// A projector a bus serves (`name`, `handler`) handed `book` once,
    /// its failure classed as an inline projector's is, by the one
    /// classifier ([`project_once`]: a panic or its own ABORTED is its
    /// bug): a retryable one held (the bus retries it, on its delay), but
    /// on its `last` attempt dead-lettered at its cap (`attempt` its
    /// retries so far); any other dead-lettered at once. Its letter is
    /// kept in the store, placed at `at`, stamped `now`. Failed, the
    /// failure and whether its letter was kept (the bus then moves past
    /// it; else it is held).
    pub(crate) async fn project_served<S: Store>(
        &self,
        store: &S,
        (name, handler): (&str, &dyn DynProjectorHandler),
        book: &EventBook,
        (at, attempt, last): (Option<(&Cover, u64)>, u32, bool),
        now: prost_types::Timestamp,
    ) -> Result<(), (Report, bool)> {
        let request = cpb::ProjectRequest {
            events: Some(book.clone()),
        };
        let (error, retryable) = match project_once(name, handler, &request).await {
            Ok(()) => return Ok(()),
            Err(failed) => failed,
        };
        let error = KernelError::Router(error);
        let failure = Report::of(&error);
        if retryable && !last {
            return Err((failure, false));
        }
        let letters = CallLetters::new(self.dead_letters, Some(now));
        let payload = Payload::RejectedEvents(book.clone());
        let component = Component::projector(name);
        match retryable {
            true => write_at_cap(&letters, payload, component, Cause::Kernel(&error), attempt),
            false => dead_letter::write(&letters, payload, component, Cause::Kernel(&error)),
        }
        let mut port = StorePort::new(store, &letters, self.publishing());
        match port.write_letters(at).await {
            Ok(()) => Err((failure, true)),
            Err(error) => Err((Report::of(&KernelError::Store(error)), false)),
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
        (source, recorded): (&Cover, u64),
        page: &EventPage,
        now: prost_types::Timestamp,
    ) -> Result<Recorded, Failure<Infallible>> {
        let sampled = sampled(now);
        let letters = CallLetters::new(self.dead_letters, Some(sampled.now));
        let mut port = StorePort::new(store, &letters, self.publishing());
        let mut run = Run::new(self, &sampled, &letters);
        if angzarr_router::page_event(page).is_none() {
            let position = Advance {
                handler: &manager.name,
                stream: source,
                held: recorded,
                next: page.plain_sequence() + 1,
            };
            // Landed or covered, the step is done.
            let marked = step_mark(store, &position).await;
            return marked
                .map(|_| Recorded::default())
                .map_err(|e| Failure::Kernel(KernelError::Store(e)));
        }
        let stepped = match run.parts(source, page, &[]).await {
            Ok(parts) => {
                let step = run.run_manager(&mut port, manager, source, (recorded, &parts), &[]);
                step.await
            }
            Err(failed) => Err(failed),
        };
        self.settled(run, &mut port, stepped).await
    }

    /// Send every output `manager`, a process manager a bus serves, left
    /// owed in the outbox, each as [`Kernel::manage_served`] sends one, at
    /// `now`, then settle what they wrote. An output whose trigger does not
    /// upcast stays owed, unsent (upcasting.md §5). Only a store failure is
    /// answered, the relay's reads', one inside a sent step or one keeping
    /// its dead letters, whatever failed before it, and an upcaster that
    /// could not be reached ([`Run::relay_owed_of`],
    /// [`Self::settled_on_open`]); the output stays owed unless its step
    /// gave up at the retry cap. A step's own failure is the kernel's,
    /// dead-lettered or left owed, and answered `Ok`.
    pub(crate) async fn relay_owed_served<S: Store + Outbox>(
        &self,
        store: &S,
        manager: &ProcessManagerEntry,
        now: prost_types::Timestamp,
    ) -> Result<(), KernelError> {
        let sampled = sampled(now);
        let letters = CallLetters::new(self.dead_letters, Some(sampled.now));
        let mut port = StorePort::new(store, &letters, self.publishing());
        let mut run = Run::new(self, &sampled, &letters);
        let relayed = run.relay_owed_of(&mut port, manager).await;
        self.settled_on_open(run, &mut port, relayed).await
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
        let letters = CallLetters::new(self.dead_letters, Some(now));
        let error = KernelError::PredecessorMissing {
            stream: stream.clone(),
            sequence,
            missing,
        };
        let payload = Payload::RejectedEvents(EventBook {
            cover: Some(stream.clone()),
            ..EventBook::default()
        });
        dead_letter::write(&letters, payload, component, Cause::Kernel(&error));
        let mut port = StorePort::new(store, &letters, self.publishing());
        port.write_letters(Some((stream, sequence))).await
    }
}

impl Run<'_> {
    /// Deliver `order` (outbox `entry`) as a step of its own in its target,
    /// then clear the entry once the step is done: landed, settled by its
    /// dead letter, a refusal translated (or its ReactToRefusal's bug
    /// dead-lettered), a handler's bug dead-lettered, a policy's fact its
    /// destination refuses as bad output (its trigger dead-lettered; done
    /// unless the kernel stays at a policy's bug, [`OnPolicyBug::Stay`]),
    /// or a failure given up at its cap. A failure the kernel would run again (a store's, a
    /// retryable one with retries off) leaves the entry pending.
    async fn relay<S: Store + Outbox, P: Port>(
        &mut self,
        store: &S,
        port: &mut P,
        policy: &PolicyEntry,
        event: &EventBook,
        order: Order,
        entry: &OutboxEntry,
    ) -> Result<(), Failed> {
        let path = vec![Step {
            stream: order.cover().clone(),
            cause: order.trigger().clone(),
        }];
        let (done, failed) = match order.check_logged(self.registry.catalog(), self.letters, event)
        {
            Err(m) => (true, Some(StepError::Kernel(KernelError::Malformed(m)))),
            Ok(checked) => {
                let relaying = (store, policy, event, entry);
                self.step_relayed(port, relaying, checked, &path).await
            }
        };
        if done {
            let cleared = self.clear_lettered(store, entry, order.trigger()).await;
            cleared.map_err(|e| (path.clone(), StepError::Kernel(KernelError::Store(e))))?;
        }
        match failed {
            Some(error) => Err((path, error)),
            None => Ok(()),
        }
    }

    /// `checked`'s step, and what came of it: whether its entry is done,
    /// and its failure.
    async fn step_relayed<S: Store + Outbox, P: Port>(
        &mut self,
        port: &mut P,
        (store, policy, event, entry): (&S, &PolicyEntry, &EventBook, &OutboxEntry),
        checked: Checked,
        path: &[Step],
    ) -> (bool, Option<StepError>) {
        let delivered = checked.identify(self.sampled);
        let raised = self.letters.count();
        let failure = match self.step(port, delivered.clone(), &[]).await {
            Ok(stepped) => {
                self.enqueue(stepped, path.to_vec());
                return (true, None);
            }
            Err(failure) => failure,
        };
        if self.settled_by_letter(&delivered, &failure, raised) {
            return (true, None);
        }
        match failure {
            // A fact not parked stays pending, relayed again (decision
            // 14.120); but a fact its destination
            // refuses as the policy's bad output dead-letters its trigger,
            // and is done as the kernel's policy bug setting says
            // (C-1068, C-1076).
            failure if delivered.arm() == Arm::Fact => {
                match self.bad_fact(policy, event, failure) {
                    Ok(step) => (self.policy_bug == OnPolicyBug::MovePast, Some(step)),
                    Err(failure) => (false, Some(step_error(failure))),
                }
            }
            Failure::Rejected(rejected) => {
                let refused = (&rejected, &delivered);
                let failed = Box::pin(self.translated(store, port, policy, event, entry, refused));
                (false, failed.await)
            }
            Failure::Kernel(KernelError::Router(error)) if route::is_handler_fault(&error) => {
                let error = KernelError::Router(error);
                if self.letters.count() == raised {
                    dead_letter::write_command(
                        self.letters,
                        self.registry.catalog(),
                        &delivered,
                        &error,
                    );
                }
                (true, Some(StepError::Kernel(error)))
            }
            failure => {
                let done = self.retried(&failure, Caller::Kernel) || given_up(&failure);
                (done, Some(step_error(failure)))
            }
        }
    }
}

impl Run<'_> {
    /// Clear `entry`, its step done, with the dead letters the step raised
    /// (placed at its `trigger` where a letter names no place of its own):
    /// a relayed step has no caller left, and once its entry is cleared its
    /// letter is the only record of it (dead_letter.rs, owner ruling Q5).
    /// The entry's origin's letters land in the clear's own write; another
    /// component's (the target's) each in that component's write, first,
    /// so a crash between leaves the entry pending, never a step cleared
    /// without its letter (a letter is keyed by its place: written again,
    /// it is the one letter).
    async fn clear_lettered<S: Store + Outbox>(
        &self,
        store: &S,
        entry: &OutboxEntry,
        trigger: &EventRef,
    ) -> Result<(), StoreError> {
        let at = (trigger.stream.as_ref())
            .map(|stream| (stream, trigger.sequence.unwrap_or_default().sequence));
        let letters = self.letters.place(at);
        let (own, others): (Vec<DeadLetter>, Vec<DeadLetter>) = (letters.into_iter())
            .partition(|letter| letter.letter.source_component == entry.origin);
        write_owned_letters(store, &others).await?;
        let id = std::slice::from_ref(&entry.id);
        if own.is_empty() {
            store.clear(&entry.origin, id).await?;
        } else {
            let write = Write {
                cleared: id,
                dead_letters: &own,
                ..Write::by(&entry.origin)
            };
            store.write(write).await?;
        }
        Ok(())
    }

    /// `delivered`, refused with `rejected`: its policy's ReactToRefusal
    /// answers as React does (decision 14.140), its outputs checked and
    /// stamped ([`Run::react_to_refusal`]), which replace the refused
    /// command's outbox `entry` in one write, and are relayed in turn.
    /// ReactToRefusal's failure is the policy's bug, the refused command
    /// dead-lettered and its entry cleared. Of the failures, a store failure
    /// whatever failed before it, else the first ([`keep_failure`]); the
    /// entry is done either way.
    async fn translated<S: Store + Outbox, P: Port>(
        &mut self,
        store: &S,
        port: &mut P,
        policy: &PolicyEntry,
        event: &EventBook,
        entry: &OutboxEntry,
        (rejected, delivered): (&Rejected, &Identified),
    ) -> Option<StepError> {
        let orders = match self
            .react_to_refusal(policy, event, (rejected, delivered))
            .await
        {
            Ok(orders) => orders,
            Err(failed) => {
                let cleared = self
                    .clear_lettered(store, entry, &trigger_of(delivered))
                    .await;
                return match cleared {
                    Ok(_) => Some(failed),
                    Err(e) => Some(StepError::Kernel(KernelError::Store(e))),
                };
            }
        };
        let replacing: Vec<OutboxEntry> = orders
            .iter()
            .map(|order| process_manager::entry(policy.name(), order))
            .collect();
        let swap = Write {
            outbox: &replacing,
            cleared: std::slice::from_ref(&entry.id),
            ..Write::by(policy.name())
        };
        if let Err(e) = store.write(swap).await {
            return Some(StepError::Kernel(KernelError::Store(e)));
        }
        let mut failed = None;
        for (order, replacing) in orders.into_iter().zip(&replacing) {
            let relayed = Box::pin(self.relay(store, port, policy, event, order, replacing)).await;
            if let Err(met) = relayed {
                failed = Some(keep_failure(failed, met));
            }
        }
        failed.map(|(_, error)| error)
    }
}

/// The trigger `delivered`, a policy's reaction, answers.
fn trigger_of(delivered: &Identified) -> EventRef {
    delivered.causation().cloned().unwrap_or_default()
}

/// What a served step samples: `now`, and no minted id (no command of its
/// own is identified by one).
fn sampled(now: prost_types::Timestamp) -> Sampled {
    Sampled {
        now,
        command_id: angzarr_proto::v1::Uuid::default(),
    }
}
