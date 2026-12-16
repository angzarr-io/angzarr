//! The write lock's hook: told once as a write takes the lock and once as
//! it ends, however it ends.

use std::sync::Mutex;

use super::*;

/// What a hook was told, in order.
#[derive(Default)]
struct Told(Mutex<Vec<String>>);

impl WriteLockHook for Told {
    fn taken(&self) -> u64 {
        let mut told = self.0.lock().unwrap();
        told.push("taken".to_string());
        told.len() as u64
    }

    fn released(&self, taken: u64) {
        self.0.lock().unwrap().push(format!("released {taken}"));
    }
}

/// Why: a write that fails or is dropped between taking the lock and
/// ending must still be released, or the runtime would report a writer
/// wedged that is long gone (decision 14.164). The hold is released as it
/// drops, with the number its take answered; with no hook nothing is told.
#[test]
fn a_hold_is_released_as_it_drops_with_its_takes_number() {
    let told = Told::default();
    {
        let _held = LockHeld::taken(Some(&told));
        assert_eq!(*told.0.lock().unwrap(), ["taken"]);
    }
    assert_eq!(*told.0.lock().unwrap(), ["taken", "released 1"]);
    drop(LockHeld::taken(None));
    assert_eq!(told.0.lock().unwrap().len(), 2);
}
