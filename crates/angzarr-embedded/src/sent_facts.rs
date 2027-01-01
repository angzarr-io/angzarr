//! An ingester's step on one fact of its buffer: sent to its aggregate as it was handed in,
//! under the id of its record.

use super::*;
use angzarr_ports::buffer::fact_of;

impl Kernel {
    /// The fact in `page`, of an ingester's line, sent to the aggregate that it names, a few
    /// times under its one id while that fails.
    ///
    /// # Errors
    ///
    /// Nothing says that it was recorded: it is sent again under the same id, and an
    /// aggregate that has it answers that it has. [`Ended::Over`], where its stream is
    /// over ([`is_over`]).
    // @spec INGEST-SEND-001
    pub(crate) async fn send_fact<S: Store>(
        &self,
        store: &S,
        page: &EventPage,
        tries: &Attempts<'_>,
    ) -> Result<(), Ended> {
        let kept = || async move {
            let book = fact_of(page).and_then(|kept| kept.fact);
            let checked = check(book.unwrap_or_default(), self.registry().catalog());
            checked.map_err(KernelError::Malformed)
        };
        let fact = tries.trying(kept).await?.identify();
        let sent = self.fact_kept_sent(store, &fact, tries).await;
        let met = sent.as_ref().err().map_or(Some(Met::Taken), Met::of);
        tries.at.met(fact.aggregate(), met);
        sent
    }

    /// `fact`, sent a few times.
    async fn fact_kept_sent<S: Store>(
        &self,
        store: &S,
        fact: &Identified,
        tries: &Attempts<'_>,
    ) -> Result<(), Ended> {
        let mut port = self.port(store);
        let mut run = Run::new(self, self.time().now());
        let mut sending = tries.sending(Some(fact.command_id()));
        loop {
            let sent = run.fact_sent(&mut port, fact);
            match sent.instrument(tries.at.step()).await {
                Ok(Sent::Over(error)) => return Err(tries.over(error)),
                Ok(_) => return Ok(()),
                Err(error) => sending.again(error).await?,
            }
        }
    }
}

impl Run<'_> {
    /// `fact`, an ingester's, sent once, as a step of its own, and what became of it. An
    /// aggregate that takes none of its type fails on it, though any may take it: its
    /// source was told that it is saved.
    async fn fact_sent<S: Store>(
        &mut self,
        port: &mut StorePort<'_, S>,
        fact: &Identified,
    ) -> Result<Sent, KernelError> {
        let mut arrival = log::Arrival::of(fact, self.kernel.registry().catalog());
        let failure = match self.sent_on(port, fact).await {
            Ok(taken) => {
                arrival.taken(taken);
                return Ok(Sent::Taken);
            }
            Err(failure) => failure,
        };
        arrival.not_taken(&failure, false);
        let over = is_over(&failure);
        match failure {
            Failure::Kernel(error) if over => Ok(Sent::Over(error)),
            Failure::Kernel(error) => Err(error),
            Failure::Rejected(rejected) => Err(undeclared(rejected.refusal_object())),
        }
    }
}
