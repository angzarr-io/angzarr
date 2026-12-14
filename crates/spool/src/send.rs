//! `Send` where there are threads: on every target but `wasm32`,
//! [`MaybeSend`] is `Send` and [`MaybeSync`] is `Sync`; on `wasm32` they
//! bound nothing. The same definition as angzarr's ports' (angzarr-proto's
//! `send.rs`), copied, not depended on: this crate depends on no angzarr
//! crate. A type that is one is the other's too, since both are blanket
//! implementations over the same bound.

#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSend: Send {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Send + ?Sized> MaybeSend for T {}

#[cfg(target_arch = "wasm32")]
pub trait MaybeSend {}
#[cfg(target_arch = "wasm32")]
impl<T: ?Sized> MaybeSend for T {}

#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSync: Sync {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Sync + ?Sized> MaybeSync for T {}

#[cfg(target_arch = "wasm32")]
pub trait MaybeSync {}
#[cfg(target_arch = "wasm32")]
impl<T: ?Sized> MaybeSync for T {}
