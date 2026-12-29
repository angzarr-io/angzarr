//! The marker of a function that its author has not written ([`unwritten!`]). This
//! file stands alone: angzarr-codegen's tests compile it by itself, for a use of
//! the marker warns, and this workspace denies warnings.

/// A failure that says that the author wrote no answer: what a function that has the
/// marker [`unwritten!`](crate::unwritten) fails with.
pub trait Unwritten {
    /// The failure of the function whose marker is `at` this file and line.
    fn unwritten(at: &'static str) -> Self;
}

/// Marks a function as not written yet: it builds with a warning that shows `$what`
/// at the marker's line, and fails when it is run. The function's author deletes the
/// line; what is below it is then what the function does.
#[macro_export]
macro_rules! unwritten {
    ($what:literal) => {{
        #[deprecated(note = $what)]
        const UNWRITTEN: bool = true;
        if UNWRITTEN {
            return ::core::result::Result::Err($crate::Unwritten::unwritten(::core::concat!(
                ::core::file!(),
                ":",
                ::core::line!()
            )));
        }
    }};
}
