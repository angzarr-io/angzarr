//! [`Maildir`]: a queue in a directory the host gives, every file call
//! through the host's [`Fs`].
//!
//! | Path | What |
//! |---|---|
//! | `queue.json` | the metadata: the guarantee, stamped when the queue is created ([`envelope`](crate::envelope)) |
//! | `sequence` | the last sequence number given, in decimal |
//! | `lock` | the queue's lock (a flock): an open's stamp, a put's sequence and landing, a claim, a hold |
//! | `consumers/<consumer>` | each consumer's liveness lock, held while it lives |
//! | `tmp/` | a put's file while it is written; never read |
//! | `new/` | the entries waiting, by [`name`](crate::name) |
//! | `cur/` | the entries claimed, each named for its claimant |
//! | `dead/` | the entries dead-lettered, kept |
//! | `bad/` | the files no entry this build reads, kept, never deleted |
//!
//! Each entry is one file of one JSON line, its envelope.
//!
//! Every lock is tried once and never waited for: one held elsewhere
//! answers [`QueueError::Busy`] with nothing done, for the host to retry.
//! A spend and a dead letter take no lock.
//!
//! - **A put** takes the lock, raises the sequence, writes `tmp/`, syncs
//!   the file, renames it into `new/` (never over a file) and syncs `new/`;
//!   then lets the lock go. Landing under the lock is what makes the
//!   sequence the order: no entry lands after a later one. The host may opt
//!   out of the syncs ([`Durability::Unsynced`]).
//! - **A claim** takes the lock, reads `cur/` (an entry of a living
//!   consumer blocks its ordering key; one whose consumer's liveness lock
//!   is free is a leftover, handed first) and `new/` (each ordering key's
//!   head, its `not before` passed), and renames the chosen entry into
//!   `cur/` under the consumer's name: atomic, so two consumers never hold
//!   one entry.
//! - **A settle** removes the entry (`Handled`, and `Unconfirmed` under
//!   at-most-once), renames it back into `new/` under its sequence with its
//!   attempt one more and its `not before` (`Held`, under the lock), or
//!   into `dead/` (`DeadLettered`).
//! - A file this build cannot read is moved to `bad/` (an entry under its
//!   name as it waited, without its claimant) and reported, never deleted.
//! - With [`Durability::Synced`], a claim syncs `cur/` and `new/`, and a
//!   hold `new/`, before it returns: at most once rests on a claim that
//!   survives the machine.
//!
//! - **A sweep** ([`Maildir::sweep`], when the host calls it) takes the
//!   lock and removes every file in `tmp/` (a put writes there only under
//!   the lock, so each is a put that died) and each liveness lock file no
//!   consumer holds. A sweep that fails partway reports what it removed
//!   before the failure ([`SweepError`]).
//!
//! A consumer is a `Maildir` value: it takes its liveness lock at its first
//! claim and removes it when dropped. A consumer that dies (or is dropped)
//! holding claims leaves them in `cur/`, leftovers to the next claim of any
//! consumer.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::future::{ready, Future};
use std::io::{self, ErrorKind, Write};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use file_lock::{LockError, Locked};
use file_system::{Fs, Kind, Open, Perms};
use os::Mode;
use serde::de::DeserializeOwned;
use serde::Serialize;
use uuid::Uuid;

use crate::envelope::{self, v1, Unread};
use crate::name::{self, Name};
use crate::{
    order, Clock, Codec, Delivery, Guarantee, Json, MaybeSend, Next, Queue, QueueError, Settle,
    Settled, SweepError, Undecoded, Unreadable,
};

/// A file of the queue's: its owner's alone.
const PRIVATE_FILE: Mode = Mode::PRIVATE_FILE;
/// How the metadata and the sequence are written.
const PRIVATE: Perms = Perms::Exact(Mode::PRIVATE_FILE);

/// A put's scratch directory: never read.
pub const TMP: &str = "tmp";
/// The entries waiting.
pub const NEW: &str = "new";
/// The entries claimed.
pub const CUR: &str = "cur";
/// The entries dead-lettered, kept.
pub const DEAD: &str = "dead";
/// The files no entry this build reads, kept.
pub const BAD: &str = "bad";

/// Whether a put syncs its file and `new/` before it returns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Durability {
    /// Synced: an entry put survives a crash of the machine.
    #[default]
    Synced,
    /// Not synced: faster, and an entry put, claimed or held may be lost
    /// or come back with the machine (never with the process alone). The
    /// sequence file and the metadata are written whole and synced either
    /// way (rust-support's `write_atomic`).
    Unsynced,
}

/// What [`Maildir::sweep`] removed: names, sorted.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Swept {
    /// The files removed from `tmp/`: puts that died before they landed.
    pub tmp: Vec<String>,
    /// The liveness lock files removed from `consumers/`: consumers gone.
    pub consumers: Vec<String>,
}

/// A claimed entry's handle: its file's name in `cur/`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Token(String);

impl Token {
    /// Its file's name in `cur/`.
    pub fn name(&self) -> &str {
        &self.0
    }
}

/// The queue's metadata.
const META: &str = "queue.json";
/// The last sequence number given.
const SEQUENCE: &str = "sequence";
/// The queue's lock.
const LOCK: &str = "lock";
/// The consumers' liveness locks.
const CONSUMERS: &str = "consumers";

/// The queue's directories: its owner's alone.
const PRIVATE_DIR: Mode = Mode::from_bits(0o700);

/// A queue in a directory, as one consumer (and writer) holds it.
pub struct Maildir<M, C = Json> {
    fs: Arc<dyn Fs>,
    dir: PathBuf,
    guarantee: Guarantee,
    clock: Arc<dyn Clock>,
    codec: C,
    durability: Durability,
    /// Its name among the consumers: random.
    consumer: String,
    /// Its liveness lock, taken at its first claim.
    alive: Mutex<Option<Locked>>,
    body: PhantomData<fn() -> M>,
}

impl<M: Serialize + DeserializeOwned> Maildir<M, Json> {
    /// The queue in `dir` (an absolute path) on `fs`, its bodies serde's
    /// JSON, its puts synced: created with `guarantee` if it is not there,
    /// else opened, refused unless it was created with `guarantee`.
    /// `exactly-once` is refused ([`QueueError::Unsupported`]) before
    /// anything is touched; the queue's lock held elsewhere answers
    /// [`QueueError::Busy`], for the host to open it again.
    pub fn open(
        fs: Arc<dyn Fs>,
        dir: impl Into<PathBuf>,
        guarantee: Guarantee,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, QueueError> {
        Maildir::open_with(fs, dir, guarantee, clock, Json, Durability::Synced)
    }
}

impl<M, C: Codec<M>> Maildir<M, C> {
    /// [`Maildir::open`], its bodies through `codec`, its puts as
    /// `durability` says.
    pub fn open_with(
        fs: Arc<dyn Fs>,
        dir: impl Into<PathBuf>,
        guarantee: Guarantee,
        clock: Arc<dyn Clock>,
        codec: C,
        durability: Durability,
    ) -> Result<Self, QueueError> {
        let guarantee = order::supported(guarantee)?;
        let queue = Maildir {
            fs,
            dir: dir.into(),
            guarantee,
            clock,
            codec,
            durability,
            consumer: Uuid::new_v4().simple().to_string(),
            alive: Mutex::new(None),
            body: PhantomData,
        };
        queue.make_dirs()?;
        let _lock = queue.lock()?;
        queue.stamp()?;
        Ok(queue)
    }

    /// Its directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Remove what nothing alive can still own, when the host says (spool
    /// starts no timer): the files in `tmp/`, puts that died before they
    /// landed, and the liveness lock files in `consumers/` no consumer
    /// holds, consumers gone. Under the queue's lock, tried once: held
    /// elsewhere, [`QueueError::Busy`] with nothing removed. A put writes
    /// `tmp/` only under that lock, so none is mid-write while a sweep
    /// holds it; a living consumer holds its liveness lock, so its file is
    /// kept, and one taking it re-takes it at a new file (rust-support's
    /// `file-lock` re-checks the path). A dead consumer's claims stay in
    /// `cur/`, leftovers to the next claim. A failure ends the sweep, and
    /// carries what it removed before it ([`SweepError::swept`]).
    pub fn sweep(&self) -> Result<Swept, SweepError> {
        let mut swept = Swept::default();
        let outcome = self.sweep_into(&mut swept);
        swept.tmp.sort();
        swept.consumers.sort();
        match outcome {
            Ok(()) => Ok(swept),
            Err(cause) => Err(SweepError {
                swept,
                cause: Box::new(cause),
            }),
        }
    }

    /// [`Maildir::sweep`]'s removals, each recorded in `swept` as it is made.
    fn sweep_into(&self, swept: &mut Swept) -> Result<(), QueueError> {
        let _lock = self.lock()?;
        for name in self.list(TMP)? {
            self.remove(TMP, &name)?;
            swept.tmp.push(name);
        }
        for consumer in self.list(CONSUMERS)? {
            if consumer != self.consumer && self.gone(&consumer)? {
                swept.consumers.push(consumer);
            }
        }
        Ok(())
    }

    /// `name` in `sub`, removed.
    fn remove(&self, sub: &str, name: &str) -> Result<(), QueueError> {
        let path = self.path(sub, name);
        (self.fs.remove_file(&path)).map_err(|e| failed(Failed::Remove, &path, &e))
    }

    /// Whether `consumer` is gone (its liveness lock free): if so, its lock
    /// file removed while its lock is held here.
    fn gone(&self, consumer: &str) -> Result<bool, QueueError> {
        let path = self.path(CONSUMERS, consumer);
        match try_lock(&*self.fs, &path).map_err(|cause| QueueError::Lock { cause })? {
            Some(_gone) => self.remove(CONSUMERS, consumer).map(|()| true),
            None => Ok(false),
        }
    }

    /// `name` in the queue's `sub`.
    fn path(&self, sub: &str, name: &str) -> PathBuf {
        self.dir.join(sub).join(name)
    }

    /// The queue's directories, made if missing.
    fn make_dirs(&self) -> Result<(), QueueError> {
        for sub in [TMP, NEW, CUR, DEAD, BAD, CONSUMERS] {
            let dir = self.dir.join(sub);
            (self.fs.create_dir_all(&dir, PRIVATE_DIR)).map_err(|e| QueueError::Dir {
                path: shown(&dir),
                ext_err_txt: e.to_string(),
            })?;
        }
        Ok(())
    }

    /// The queue's lock, held until dropped; tried once.
    fn lock(&self) -> Result<Locked, QueueError> {
        held_now(&*self.fs, &self.dir.join(LOCK))
    }

    /// The metadata stamped with the guarantee if there is none, else
    /// checked against it. Under the lock.
    fn stamp(&self) -> Result<(), QueueError> {
        let path = self.dir.join(META);
        let bytes = match self.fs.read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == ErrorKind::NotFound => {
                let meta = v1::Meta {
                    schema_version: envelope::SCHEMA_VERSION,
                    guarantee: self.guarantee,
                };
                return (self
                    .fs
                    .write_atomic(&path, &envelope::encode(&meta), PRIVATE))
                .map_err(|e| failed(Failed::Write, &path, &e));
            }
            Err(e) => return Err(failed(Failed::Read, &path, &e)),
        };
        let meta = envelope::decode(&envelope::metas(), &bytes).map_err(|why| match why {
            Unread::Version(cause) => QueueError::Meta {
                path: shown(&path),
                cause,
            },
            Unread::Corrupt(ext_err_txt) => QueueError::MetaCorrupt {
                path: shown(&path),
                ext_err_txt,
            },
            Unread::NotOneLine => QueueError::MetaCorrupt {
                path: shown(&path),
                ext_err_txt: String::from_utf8_lossy(&bytes).into_owned(),
            },
        })?;
        if meta.guarantee != self.guarantee {
            return Err(QueueError::GuaranteeMismatch {
                queue: shown(&self.dir),
                stamped: meta.guarantee.name().to_string(),
                asked: self.guarantee.name().to_string(),
            });
        }
        Ok(())
    }

    /// Sync `dir`, if puts are synced.
    fn sync(&self, dir: &Path) -> Result<(), QueueError> {
        if self.durability == Durability::Unsynced {
            return Ok(());
        }
        (self.fs.sync_dir(dir)).map_err(|e| failed(Failed::Write, dir, &e))
    }

    /// The names of the plain files in `sub`, sorted (a name that is not
    /// UTF-8 is no entry's, and left alone).
    fn list(&self, sub: &str) -> Result<Vec<String>, QueueError> {
        let dir = self.dir.join(sub);
        let listed = (self.fs.read_dir(&dir)).map_err(|e| failed(Failed::List, &dir, &e))?;
        Ok((listed.into_iter())
            .filter(|entry| entry.kind == Kind::File)
            .filter_map(|entry| entry.name.into_string().ok())
            .collect())
    }

    /// The next sequence number, raised in its file. Under the lock.
    fn raise(&self) -> Result<u64, QueueError> {
        let path = self.dir.join(SEQUENCE);
        let last = match self.fs.read(&path) {
            Ok(bytes) => (std::str::from_utf8(&bytes).ok())
                .and_then(|text| text.parse::<u64>().ok())
                .ok_or_else(|| QueueError::Sequence {
                    path: shown(&path),
                    found: String::from_utf8_lossy(&bytes).into_owned(),
                })?,
            Err(e) if e.kind() == ErrorKind::NotFound => 0,
            Err(e) => return Err(failed(Failed::Read, &path, &e)),
        };
        let next = last.saturating_add(1);
        (self
            .fs
            .write_atomic(&path, next.to_string().as_bytes(), PRIVATE))
        .map_err(|e| failed(Failed::Write, &path, &e))?;
        Ok(next)
    }

    fn put_now(&self, key: &str, ordering_key: Option<&str>, body: &M) -> Result<u64, QueueError> {
        if key.is_empty() {
            return Err(QueueError::KeyEmpty);
        }
        let group = name::group_of(ordering_key)?;
        let payload = self.codec.encode(body)?;
        let time = order::nanos(self.clock.now());
        let _lock = self.lock()?;
        let sequence = self.raise()?;
        let line = envelope::encode(&v1::Envelope {
            schema_version: envelope::SCHEMA_VERSION,
            key: key.to_string(),
            ordering_key: ordering_key.map(str::to_string),
            sequence,
            time,
            payload,
        });
        let tmp = self.path(TMP, &format!("{sequence}.{}", Uuid::new_v4().simple()));
        let new = self.path(NEW, &Name::new(sequence, &group).waiting());
        self.land(&tmp, &new, &line)?;
        self.sync(&self.dir.join(NEW))?;
        Ok(sequence)
    }

    /// `line` written to `tmp` (created there, never over a file), synced,
    /// and renamed to `new` (never over one). A file made and not landed is
    /// removed.
    fn land(&self, tmp: &Path, new: &Path, line: &[u8]) -> Result<(), QueueError> {
        let file = (self.fs.open(tmp, Open::CreateNew(PRIVATE_FILE)))
            .map_err(|e| failed(Failed::Write, tmp, &e))?;
        let landed = (self.fill(file, tmp, line)).and_then(|()| self.fs.rename_noreplace(tmp, new));
        landed.map_err(|e| {
            // The file is this put's own: removing it leaves the queue as it
            // was; if even that fails, `tmp/` is never read.
            let _ = self.fs.remove_file(tmp);
            failed(Failed::Write, tmp, &e)
        })
    }

    /// `line` written through `file` (at `tmp`), and synced if puts are.
    fn fill(&self, mut file: File, tmp: &Path, line: &[u8]) -> io::Result<()> {
        file.write_all(line)?;
        match self.durability {
            Durability::Synced => self.fs.sync_file(&file, tmp),
            Durability::Unsynced => Ok(()),
        }
    }

    /// This consumer's liveness lock, taken if it does not hold it yet:
    /// tried once, [`QueueError::Busy`] while another holds it.
    fn live(&self) -> Result<(), QueueError> {
        let mut alive = self.alive.lock().unwrap_or_else(PoisonError::into_inner);
        if alive.is_none() {
            let path = self.path(CONSUMERS, &self.consumer);
            *alive = Some(held_now(&*self.fs, &path)?);
        }
        Ok(())
    }

    /// Whether `consumer` lives: its liveness lock is held. One found free
    /// is gone, and its lock file removed.
    fn lives(&self, consumer: &str) -> Result<bool, QueueError> {
        let path = self.path(CONSUMERS, consumer);
        match try_lock(&*self.fs, &path).map_err(|cause| QueueError::Lock { cause })? {
            Some(_gone) => {
                // Removed while its lock is held here: nobody holds it.
                let _ = self.fs.remove_file(&path);
                Ok(false)
            }
            None => Ok(true),
        }
    }

    fn try_next_now(&self) -> Result<Option<Next<Token, M>>, QueueError> {
        self.live()?;
        let _lock = self.lock()?;
        let now = order::nanos(self.clock.now());
        let mut blocked = BTreeSet::new();
        let mut lives = BTreeMap::new();
        for raw in self.list(CUR)? {
            let Some((name, consumer)) = Name::parse_claimed(&raw) else {
                return self.set_aside(CUR, &raw, &raw, Why::Name).map(Some);
            };
            let living = match lives.get(&consumer) {
                Some(living) => *living,
                None => {
                    let living = consumer == self.consumer || self.lives(&consumer)?;
                    lives.insert(consumer, living);
                    living
                }
            };
            if !living {
                return self.adopt(name, &raw).map(Some);
            }
            blocked.insert(name.group);
        }
        let mut waiting = Vec::new();
        for raw in self.list(NEW)? {
            let Some(name) = Name::parse_waiting(&raw) else {
                return self.set_aside(NEW, &raw, &raw, Why::Name).map(Some);
            };
            waiting.push(order::Waiting {
                sequence: name.sequence,
                group: name.group.clone(),
                not_before: name.not_before,
                handle: name,
            });
        }
        match order::next(waiting, &blocked, now) {
            Some(name) => self.take(&name).map(Some),
            None => Ok(None),
        }
    }

    /// The leftover `raw` (of `name`) in `cur/`, claimed by this consumer:
    /// delivered again, its attempt one more (at least once), or reported
    /// (at most once).
    fn adopt(&self, name: Name, raw: &str) -> Result<Next<Token, M>, QueueError> {
        let again = self.guarantee == Guarantee::AtLeastOnce;
        let aside = name.waiting();
        let adopted = Name {
            attempt: name.attempt.saturating_add(u32::from(again)),
            ..name
        };
        let claimed = adopted.claimed(&self.consumer);
        self.claim(&self.path(CUR, raw), &claimed)?;
        self.hand(&adopted, &claimed, !again, &aside)
    }

    /// The waiting entry `name`, claimed by this consumer and handed.
    fn take(&self, name: &Name) -> Result<Next<Token, M>, QueueError> {
        let claimed = name.claimed(&self.consumer);
        self.claim(&self.path(NEW, &name.waiting()), &claimed)?;
        self.sync(&self.dir.join(NEW))?;
        self.hand(name, &claimed, false, &name.waiting())
    }

    /// `from` renamed to `claimed` in `cur/`, and `cur/` synced.
    fn claim(&self, from: &Path, claimed: &str) -> Result<(), QueueError> {
        let to = self.path(CUR, claimed);
        (self.fs.rename_noreplace(from, &to)).map_err(|e| moving(from, &to, &e))?;
        self.sync(&self.dir.join(CUR))
    }

    /// The claimed entry `claimed` (of `name`), read: delivered, reported
    /// unconfirmed, or set aside (as `aside`, its name before this claim)
    /// when it cannot be read.
    fn hand(
        &self,
        name: &Name,
        claimed: &str,
        unconfirmed: bool,
        aside: &str,
    ) -> Result<Next<Token, M>, QueueError> {
        let path = self.path(CUR, claimed);
        let bytes = (self.fs.read(&path)).map_err(|e| failed(Failed::Read, &path, &e))?;
        let envelope = match envelope::decode(&envelope::envelopes(), &bytes) {
            Ok(envelope) => envelope,
            Err(why) => return self.set_aside(CUR, claimed, aside, Why::Line(why)),
        };
        let body = match self.codec.decode(envelope.payload) {
            Ok(body) => body,
            Err(why) => return self.set_aside(CUR, claimed, aside, Why::Body(why)),
        };
        let token = Token(claimed.to_string());
        let delivery = Delivery {
            key: envelope.key,
            ordering_key: envelope.ordering_key,
            attempt: name.attempt,
            sequence: envelope.sequence,
            time: order::time_of(envelope.time),
            body,
        };
        Ok(if unconfirmed {
            Next::Unconfirmed(token, delivery)
        } else {
            Next::Delivery(token, delivery)
        })
    }

    /// `raw` in `sub` moved to `bad/` as `aside`, kept, and reported with
    /// `why`.
    fn set_aside(
        &self,
        sub: &str,
        raw: &str,
        aside: &str,
        why: Why,
    ) -> Result<Next<Token, M>, QueueError> {
        let from = self.path(sub, raw);
        let to = self.path(BAD, aside);
        (self.fs.rename_noreplace(&from, &to)).map_err(|e| moving(&from, &to, &e))?;
        Ok(Next::Unreadable(why.at(shown(&to))))
    }

    fn settle_now(&self, token: Token, settle: Settle) -> Result<Settled, QueueError> {
        let name = Name::parse_claimed(&token.0)
            .filter(|(_, consumer)| *consumer == self.consumer)
            .map(|(name, _)| name)
            .ok_or_else(|| QueueError::NotClaimed {
                token: token.0.clone(),
            })?;
        let cur = self.path(CUR, &token.0);
        let not_claimed = || QueueError::NotClaimed {
            token: token.0.clone(),
        };
        match order::action(self.guarantee, settle) {
            order::Action::Spend(settled) => match self.fs.remove_file(&cur) {
                Ok(()) => Ok(settled),
                Err(e) if e.kind() == ErrorKind::NotFound => Err(not_claimed()),
                Err(e) => Err(failed(Failed::Remove, &cur, &e)),
            },
            order::Action::Dead => {
                let dead = self.path(DEAD, &name.waiting());
                self.settle_move(&cur, &dead, not_claimed)?;
                Ok(Settled::DeadLettered)
            }
            order::Action::Hold(after) => {
                let _lock = self.lock()?;
                let held = Name {
                    attempt: name.attempt.saturating_add(1),
                    not_before: order::not_before(order::nanos(self.clock.now()), after),
                    ..name
                };
                let new = self.path(NEW, &held.waiting());
                self.settle_move(&cur, &new, not_claimed)?;
                self.sync(&self.dir.join(NEW))?;
                Ok(Settled::Held)
            }
        }
    }

    /// The claimed entry at `cur` moved to `to`: one already gone was not
    /// claimed.
    fn settle_move(
        &self,
        cur: &Path,
        to: &Path,
        not_claimed: impl FnOnce() -> QueueError,
    ) -> Result<(), QueueError> {
        match self.fs.rename_noreplace(cur, to) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Err(not_claimed()),
            Err(e) => Err(moving(cur, to, &e)),
        }
    }
}

/// A consumer dropped lets its name go: its liveness lock file removed
/// while it holds it, then the lock. Its claims stay in `cur/`, leftovers.
impl<M, C> Drop for Maildir<M, C> {
    fn drop(&mut self) {
        let alive = self.alive.get_mut().unwrap_or_else(PoisonError::into_inner);
        if let Some(locked) = alive.take() {
            let _ = self
                .fs
                .remove_file(&self.dir.join(CONSUMERS).join(&self.consumer));
            drop(locked);
        }
    }
}

/// Why a file is no entry.
enum Why {
    Name,
    Line(Unread),
    Body(Undecoded),
}

impl Why {
    /// This, of the file now at `file`.
    fn at(self, file: String) -> Unreadable {
        match self {
            Why::Name => Unreadable::Name { file },
            Why::Line(Unread::NotOneLine) => Unreadable::NotOneLine { file },
            Why::Line(Unread::Corrupt(ext_err_txt)) => Unreadable::Corrupt { file, ext_err_txt },
            Why::Line(Unread::Version(cause)) => Unreadable::Version { file, cause },
            Why::Body(Undecoded::UnknownType { type_url }) => {
                Unreadable::UnknownType { file, type_url }
            }
            Why::Body(Undecoded::Undecodable { ext_err_txt }) => {
                Unreadable::Undecodable { file, ext_err_txt }
            }
        }
    }
}

/// The lock at `path`, tried once and never waited for: `None` while
/// another holds it. rust-support's `file_lock::lock` calls its pause each
/// time the lock is found held; this pause gives up at the first.
fn try_lock(fs: &dyn Fs, path: &Path) -> Result<Option<Locked>, LockError> {
    let mut held = false;
    let mut give_up = || {
        held = true;
        Err(LockError::Timeout {
            path: shown(path),
            waited_ms: 0,
        })
    };
    match file_lock::lock(fs, path, &mut give_up) {
        Ok(locked) => Ok(Some(locked)),
        Err(_) if held => Ok(None),
        Err(cause) => Err(cause),
    }
}

/// The lock at `path`, tried once: [`QueueError::Busy`] while another
/// holds it.
fn held_now(fs: &dyn Fs, path: &Path) -> Result<Locked, QueueError> {
    try_lock(fs, path)
        .map_err(|cause| QueueError::Lock { cause })?
        .ok_or_else(|| QueueError::Busy { lock: shown(path) })
}

/// A path as the errors show it.
fn shown(path: &Path) -> String {
    path.display().to_string()
}

/// What a call on a path that failed was doing.
#[derive(Clone, Copy)]
enum Failed {
    Write,
    Read,
    List,
    Remove,
}

/// The error of a call doing `what` on `path` that failed with `e`.
fn failed(what: Failed, path: &Path, e: &io::Error) -> QueueError {
    let (path, ext_err_txt) = (shown(path), e.to_string());
    match what {
        Failed::Write => QueueError::Write { path, ext_err_txt },
        Failed::Read => QueueError::Read { path, ext_err_txt },
        Failed::List => QueueError::List { path, ext_err_txt },
        Failed::Remove => QueueError::Remove { path, ext_err_txt },
    }
}

/// A rename of `from` to `to` that failed with `e`.
fn moving(from: &Path, to: &Path, e: &io::Error) -> QueueError {
    QueueError::Move {
        from: shown(from),
        to: shown(to),
        ext_err_txt: e.to_string(),
    }
}

/// Each call does its file work when it is called, and its future is
/// ready: a Maildir waits on nothing, not even its lock.
impl<M: MaybeSend, C: Codec<M>> Queue<M> for Maildir<M, C> {
    type Token = Token;

    fn guarantee(&self) -> Guarantee {
        self.guarantee
    }

    fn put(
        &self,
        key: &str,
        ordering_key: Option<&str>,
        body: &M,
    ) -> impl Future<Output = Result<u64, QueueError>> + MaybeSend {
        ready(self.put_now(key, ordering_key, body))
    }

    fn try_next(
        &self,
    ) -> impl Future<Output = Result<Option<Next<Token, M>>, QueueError>> + MaybeSend {
        ready(self.try_next_now())
    }

    fn settle(
        &self,
        token: Token,
        settle: Settle,
    ) -> impl Future<Output = Result<Settled, QueueError>> + MaybeSend {
        ready(self.settle_now(token, settle))
    }
}

#[cfg(test)]
#[path = "maildir.test.rs"]
mod tests;
