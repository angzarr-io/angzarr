//! DefaultWallet: the wallet's implementation of its generated interface.
//! Its state is its fields, a [`Ledger`] behind them doing the arithmetic,
//! and an immutable [`WalletConfig`] the registry's factory builds it with,
//! which no event changes and no snapshot holds.

use angzarr_embedded::Timestamp;

use crate::domain::*;

/// The balance at which a wallet is rewarded, once.
pub const REWARD_AT: i64 = 100;

/// What the wallet holds, and the rules of moving it. It knows nothing of
/// commands, events or the generated layer.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Ledger {
    pub cents: i64,
    pub last_moved_at: Option<Timestamp>,
}

impl Ledger {
    pub fn balance(&self) -> i64 {
        self.cents
    }

    /// Whether the ledger covers `cents`: the overdraft refused if not.
    fn covers(&self, cents: i64) -> Result<(), WalletRefused> {
        match cents > self.cents {
            true => Err(refused(WalletRefusedReason::Overdrawn).short(cents - self.cents)),
            false => Ok(()),
        }
    }

    /// The balance in pieces of at most `chunk`, largest first.
    fn pieces(&self, chunk: i64) -> Vec<i64> {
        let mut left = self.cents;
        let mut pieces = Vec::new();
        while left > 0 {
            pieces.push(left.min(chunk));
            left -= chunk;
        }
        pieces
    }
}

/// Immutable reference configuration a wallet is built with: the most it
/// may hold. Not state: no event changes it, and no snapshot holds it.
#[derive(Clone, Debug, PartialEq)]
pub struct WalletConfig {
    pub limit: i64,
}

impl Default for WalletConfig {
    fn default() -> Self {
        WalletConfig { limit: 1000 }
    }
}

/// The state: what every handler reads and the `apply_` functions fold.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DefaultWallet {
    pub open: bool,
    pub closed: bool,
    pub rewarded: bool,
    pub ledger: Ledger,
    pub config: WalletConfig,
}

impl DefaultWallet {
    /// A fresh wallet with `config`: what the registry's factory builds.
    pub fn with(config: WalletConfig) -> DefaultWallet {
        DefaultWallet {
            config,
            ..DefaultWallet::default()
        }
    }

    /// The continuation step of a deposit, run on the wallet with the
    /// deposit applied: over the configured limit refuses the whole
    /// decision; at [`REWARD_AT`] or more, a wallet not yet rewarded earns
    /// a tenth. Once rewarded, it records nothing.
    fn settle(&self, _ctx: &Context) -> Result<DepositEmits<Self>, Failed<WalletRefused>> {
        let cents = self.ledger.balance();
        if cents > self.config.limit {
            let over = refused(WalletRefusedReason::OverLimit).cents(cents);
            return Err(over.limit(self.config.limit).into());
        }
        Ok(match cents >= REWARD_AT && !self.rewarded {
            true => Rewarded { cents: cents / 10 }.into(),
            false => DepositEmits::none(),
        })
    }
}

/// The wallet's refusal for `reason`, naming no amount yet.
pub fn refused(reason: WalletRefusedReason) -> WalletRefused {
    WalletRefused {
        reason,
        cents: 0,
        short: 0,
        limit: 0,
    }
}

impl WalletRefused {
    /// This refusal, naming `cents`.
    pub fn cents(self, cents: i64) -> WalletRefused {
        WalletRefused { cents, ..self }
    }

    /// This refusal, naming how much is `short`.
    pub fn short(self, short: i64) -> WalletRefused {
        WalletRefused { short, ..self }
    }

    /// This refusal, naming the `limit`.
    pub fn limit(self, limit: i64) -> WalletRefused {
        WalletRefused { limit, ..self }
    }
}

/// An amount that is no amount is refused.
fn positive(cents: i64) -> Result<(), WalletRefused> {
    match cents > 0 {
        true => Ok(()),
        false => Err(refused(WalletRefusedReason::NotPositive).cents(cents)),
    }
}

impl Wallet for DefaultWallet {
    /// Two events, in order.
    fn open(&self, cmd: &Open, ctx: &Context) -> Result<OpenEmits<Self>, Failed<WalletRefused>> {
        if self.open {
            return Err(refused(WalletRefusedReason::AlreadyOpen).into());
        }
        let deposited = Deposited {
            cents: cmd.bonus,
            at: ctx.recorded_at(),
        };
        Ok(OpenEmits::from(Opened {}).and(deposited))
    }

    /// One event, stamped with the context's instant (the handler has no
    /// clock), then a continuation deciding on the balance after it.
    fn deposit(
        &self,
        cmd: &Deposit,
        ctx: &Context,
    ) -> Result<DepositEmits<Self>, Failed<WalletRefused>> {
        if !self.open {
            return Err(refused(WalletRefusedReason::NotOpen).into());
        }
        positive(cmd.cents)?;
        let deposited = Deposited {
            cents: cmd.cents,
            at: ctx.recorded_at(),
        };
        Ok(DepositEmits::from(deposited).then(Self::settle))
    }

    /// Refuses by `?` on the wallet's own refusal.
    fn withdraw(
        &self,
        cmd: &Withdraw,
        _ctx: &Context,
    ) -> Result<WithdrawEmits<Self>, Failed<WalletRefused>> {
        positive(cmd.cents)?;
        self.ledger.covers(cmd.cents)?;
        Ok(Withdrew { cents: cmd.cents }.into())
    }

    /// Any number of one event, each decided from the state before any of
    /// them.
    fn sweep(
        &self,
        cmd: &Sweep,
        _ctx: &Context,
    ) -> Result<SweepEmits<Self>, Failed<WalletRefused>> {
        positive(cmd.chunk)?;
        let pieces = self.ledger.pieces(cmd.chunk).into_iter();
        Ok(pieces.fold(SweepEmits::none(), |emits, cents| {
            emits.and(Withdrew { cents })
        }))
    }

    /// One event or none: closing a closed wallet is nothing.
    fn close(
        &self,
        _cmd: &Close,
        _ctx: &Context,
    ) -> Result<CloseEmits<Self>, Failed<WalletRefused>> {
        match (self.ledger.balance(), self.closed) {
            (0, true) => Ok(CloseEmits::none()),
            (0, false) => Ok(Closed {}.into()),
            (cents, _) => Err(refused(WalletRefusedReason::NotEmpty).cents(cents).into()),
        }
    }

    fn note(&self, _cmd: &Note, _ctx: &Context) -> Result<NoteEmits<Self>, Failed<WalletRefused>> {
        Ok(Noted {}.into())
    }

    /// Refuses with either of its two typed refusals.
    fn hold(&self, cmd: &Hold, _ctx: &Context) -> Result<HoldEmits<Self>, Failed<HoldRefuses>> {
        if !self.open {
            return Err(HoldRefuses::from(WalletClosed {}).into());
        }
        match self.ledger.covers(cmd.cents) {
            Ok(()) => Ok(Held { cents: cmd.cents }.into()),
            Err(_) => {
                let short = cmd.cents - self.ledger.balance();
                Err(HoldRefuses::from(InsufficientFunds { short }).into())
            }
        }
    }

    /// A fact, never refused: a payout the wallet cannot cover records its
    /// refusal.
    fn payout(&self, fact: &Payout, _ctx: &Context) -> Result<PayoutEmits, Bug> {
        Ok(match self.ledger.covers(fact.cents) {
            Ok(()) => PaidOut { cents: fact.cents }.into(),
            Err(_) => PayoutRefused {
                cents: fact.cents,
                short: fact.cents - self.ledger.balance(),
            }
            .into(),
        })
    }

    fn gift(&self, fact: &Gift, ctx: &Context) -> Result<GiftEmits, Bug> {
        Ok(Deposited {
            cents: fact.cents,
            at: ctx.recorded_at(),
        }
        .into())
    }

    fn apply_opened(state: &mut Self, _event: &Opened, _page: &PageContext<'_>) {
        state.open = true;
    }

    fn apply_deposited(state: &mut Self, event: &Deposited, _page: &PageContext<'_>) {
        state.ledger.cents += event.cents;
        state.ledger.last_moved_at = Some(event.at);
    }

    fn apply_rewarded(state: &mut Self, event: &Rewarded, _page: &PageContext<'_>) {
        state.rewarded = true;
        state.ledger.cents += event.cents;
    }

    fn apply_withdrew(state: &mut Self, event: &Withdrew, _page: &PageContext<'_>) {
        state.ledger.cents -= event.cents;
    }

    fn apply_closed(state: &mut Self, _event: &Closed, _page: &PageContext<'_>) {
        state.closed = true;
    }

    fn apply_noted(_state: &mut Self, _event: &Noted, _page: &PageContext<'_>) {}

    fn apply_held(state: &mut Self, event: &Held, _page: &PageContext<'_>) {
        state.ledger.cents -= event.cents;
    }

    fn apply_paid_out(state: &mut Self, event: &PaidOut, _page: &PageContext<'_>) {
        state.ledger.cents -= event.cents;
    }

    fn apply_payout_refused(_state: &mut Self, _event: &PayoutRefused, _page: &PageContext<'_>) {}

    /// The wallet takes snapshots: it declares its anchor its state.
    fn snapshot(&self) -> Option<WalletState> {
        Some(WalletState {
            open: self.open,
            closed: self.closed,
            rewarded: self.rewarded,
            balance: Balance {
                cents: self.ledger.cents,
                last_moved_at: self.ledger.last_moved_at,
                ..Balance::default()
            },
        })
    }

    /// Restores the state, keeping this instance's configuration (the
    /// factory's), which no snapshot holds.
    fn restore(&mut self, state: WalletState) -> Result<(), Report> {
        self.open = state.open;
        self.closed = state.closed;
        self.rewarded = state.rewarded;
        self.ledger = Ledger {
            cents: state.balance.cents,
            last_moved_at: state.balance.last_moved_at,
        };
        Ok(())
    }
}

#[cfg(test)]
#[path = "default_wallet.test.rs"]
mod tests;
