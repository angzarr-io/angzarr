//! What the steps of event handlers send through the transactional outbox:
//! each output, an entry of the write that moved its policy's (or
//! reactor's) position past the trigger, relayed as a step of its own in
//! its target, its entry cleared once that step is done. What a crash or a
//! failure left owed is sent again before anything the policy's next step
//! sends, when its handler starts, and at each resend the host drives.

use angzarr_ports::OutboxEntry;

use super::*;
use crate::policy::Order;

impl Run<'_> {
    /// Send each output a policy left in the outbox (its write landed, its send
    /// did not: a crash, or a failure run again), as its step sends one, handed
    /// its trigger upcast as the step was (decision 14.39: the event, or its
    /// split's parts), its entry cleared once done (decision 14.118); the first
    /// failure, but a store failure wins over a step's own, whatever failed
    /// before it (owner's ruling, 2026-12-12). An entry whose trigger is no
    /// longer read is left; one whose trigger does not upcast is left too, its
    /// failure answered, as a step's on that trigger is. One whose bytes do not
    /// decode is logged ([`log::entry_undecodable`]) and cleared, never
    /// relayed, and leaves no letter: there is no message to send again.
    pub(super) async fn relay_owed<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
    ) -> Result<(), Failed> {
        let registry = self.kernel.registry();
        let mut failed = None;
        for policy in registry.all_policies() {
            if let Err(error) = self.relay_owed_of(port, policy).await {
                failed = Some(keep_failure(failed, error));
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// [`Run::relay_owed`] for `owner` alone, a registered policy.
    ///
    /// Each target's entries are sent in their order, and one left owed
    /// holds the target's later ones unsent ([`Run::relay_entries`]); the
    /// runtime's memory learns whether `owner` still owes any
    /// ([`RuntimeMemory::owes`]).
    pub(super) async fn relay_owed_of<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        owner: &PolicyEntry,
    ) -> Result<(), Failed> {
        let since = self.kernel.memory.owed_mark(owner.name());
        let relayed = self.relay_each_owed(port, owner).await;
        let still = self.owed_to.iter().any(|(name, _)| name == owner.name());
        match still || relayed.is_err() {
            true => self.kernel.memory.owe(owner),
            false => self.kernel.memory.paid(owner.name(), since),
        }
        relayed
    }

    /// What `owner`, a policy, left owed, sent before its step sends anything
    /// of its own, when the runtime's memory says it owes any
    /// ([`RuntimeMemory::owes`]): an output owed to a target is resent at the
    /// owner's next step, and holds that step's outputs to the same target
    /// behind it.
    pub(super) async fn relay_owed_first<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        owner: &PolicyEntry,
    ) -> Result<(), Failed> {
        match self.kernel.memory.owes(owner.name()) {
            true => self.relay_owed_of(port, owner).await,
            false => Ok(()),
        }
    }

    async fn relay_each_owed<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        owner: &PolicyEntry,
    ) -> Result<(), Failed> {
        let store = |e| (Vec::new(), StepError::Kernel(KernelError::Store(e)));
        let mut failed = None;
        for entry in port.owed(owner.name()).await.map_err(store)? {
            let order = match Order::unpacked(&entry.message) {
                Ok(Some(order)) => order,
                Ok(None) => continue,
                Err(undecodable) => {
                    log::entry_undecodable(owner.name(), &entry, &route::report(&undecodable));
                    let at = placed_at(&entry.trigger);
                    let cleared = port.clear_entry(owner.name(), &entry.id, (at, None), false);
                    if let Err(e) = cleared.await {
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
            let relayed = self.relay_entries(port, owner, &book, vec![order], entries);
            if let Err(error) = relayed.await {
                failed = Some(keep_failure(failed, error));
            }
        }
        failed.map_or(Ok(()), Err)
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
    /// across targets chains its outputs ([`crate::Policy`]).
    pub(super) async fn relay_entries<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        owner: &PolicyEntry,
        book: &EventBook,
        orders: Vec<Order>,
        entries: &[OutboxEntry],
    ) -> Result<(), Failed> {
        let mut failed = None;
        for (order, entry) in orders.into_iter().zip(entries) {
            if self.owes_to(owner, order.cover()) {
                // Owed behind an earlier output to its target: unsent.
                crate::log::output_owed(owner.name(), order.cover(), None);
                self.kernel.memory.owe(owner);
                continue;
            }
            let path = vec![Step {
                stream: order.cover().clone(),
                cause: order.trigger().clone(),
            }];
            let sent = Box::pin(self.send_owed(port, owner, (book, &order, entry)));
            let (done, error, parks) = sent.await;
            if done {
                let at = placed_at(order.trigger());
                let park = at.map(|(stream, _)| stream).filter(|_| parks);
                let cleared = port.clear_entry(owner.name(), &entry.id, (at, park), false);
                match (cleared.await, park) {
                    (Ok(()), Some(_)) => self.alert_halted(port, owner.name()).await,
                    (Ok(()), None) => {}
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
                self.kernel.memory.owe(owner);
            }
            if let Some(error) = error {
                failed = Some(keep_failure(failed, (path, error)));
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Whether an output of `owner`'s to `target` was left owed in this
    /// run.
    fn owes_to(&self, owner: &PolicyEntry, target: &Cover) -> bool {
        (self.owed_to.iter()).any(|(name, owed)| name == owner.name() && owed == target)
    }

    /// `order`'s step, `owner`'s output for `book` (its outbox `entry`), and
    /// what came of it ([`Run::sent`]): whether its entry is done (landed,
    /// settled by its dead letter, a handler's bug dead-lettered, a failure
    /// given up at its cap, a typed refusal its owner's refusal callback
    /// answered, or an output its destination rejects as the owner's own, its
    /// trigger dead-lettered as `owner`'s bug: the position already past it in
    /// the outbox write, whatever the failure setting says), its failure, and
    /// whether the failure is the owner's own bug found after its outbox write,
    /// which parks the trigger's stream (decision 14.168). A fact not recorded
    /// and a failure the kernel would run again leave the entry pending; so
    /// does a policy's refused command, whose entry its refusal callback's
    /// answer replaces ([`Run::translated`]).
    async fn send_owed<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        owner: &PolicyEntry,
        (book, order, entry): (&EventBook, &Order, &OutboxEntry),
    ) -> (bool, Option<StepError>, bool) {
        let logged = (self.letters as &dyn DeadLetterLog, book, owner.kind);
        let checked = match order.check_logged(self.kernel.registry().catalog(), logged) {
            Ok(checked) => checked,
            Err(m) => {
                return (
                    true,
                    Some(StepError::Kernel(KernelError::Malformed(m))),
                    false,
                )
            }
        };
        let sender = (owner.component(), book);
        let (returned, delivered) = match self.sent(port, sender, checked, &[]).await {
            Ok(Some(Unlanded::SendersBug(error))) => return (true, Some(error), true),
            Ok(unlanded) => {
                let (done, error) = unlanded.map_or((true, None), Unlanded::entry);
                return (done, error, false);
            }
            Err(refused) => refused,
        };
        let refused = (&returned, &delivered);
        let translated = self.translated(port, owner, book, entry, refused);
        (false, Box::pin(translated).await, false)
    }
}

/// Where the letters of a step `trigger` set off are placed: its stream
/// and sequence.
pub(super) fn placed_at(trigger: &EventRef) -> Option<(&Cover, u64)> {
    (trigger.stream.as_ref()).map(|stream| (stream, trigger.sequence.unwrap_or_default().sequence))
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
#[path = "outbox.test.rs"]
mod tests;
