//! DefaultTable: the scaffold of `Table`'s implementation, bodies written:
//! a seat request, naming the wallet that funds it, starts the buy-in it names; a
//! captured stake seats the player, unless the table is full.

use crate::domain::*;

/// The state: what every handler reads and the `apply_` functions fold.
#[derive(Clone, Debug, Default)]
pub struct DefaultTable {
    pub state: TableState,
}

impl Table for DefaultTable {
    fn join_table(
        &self,
        cmd: &JoinTable,
        _ctx: &Context,
    ) -> Result<JoinTableEmits<Self>, Failed<TableFull>> {
        Ok(SeatRequested {
            wallet: cmd.wallet.clone(),
            cents: cmd.cents,
            buy_in: cmd.buy_in.clone(),
        }
        .into())
    }

    fn seat_player(
        &self,
        cmd: &SeatPlayer,
        _ctx: &Context,
    ) -> Result<SeatPlayerEmits<Self>, Failed<TableFull>> {
        if self.state.seated >= SEATS {
            return Err(TableFull { seats: SEATS }.into());
        }
        Ok(Seated { cents: cmd.cents }.into())
    }

    fn apply_seat_requested(state: &mut Self, _event: &SeatRequested, _page: &PageContext<'_>) {
        state.state.requests += 1;
    }

    fn apply_seated(state: &mut Self, _event: &Seated, _page: &PageContext<'_>) {
        state.state.seated += 1;
    }

    fn snapshot(&self) -> Option<TableState> {
        Some(self.state.clone())
    }

    fn restore(&mut self, state: TableState) -> Result<(), Report> {
        self.state = state;
        Ok(())
    }
}

/// The seats at a table.
const SEATS: u32 = 1;

impl DefaultTable {
    pub fn seated(&self) -> u32 {
        self.state.seated
    }
}
