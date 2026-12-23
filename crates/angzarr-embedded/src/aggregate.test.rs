#[allow(unused_imports)]
use crate::toys::prelude::*;
mod ingest {
    //! Facts: ingested, never decided and never refused, with a read-only
    //! context.
    use crate::toys::prelude::*;
    use crate::v1::ReferenceBook;
    use crate::{ids, Payload};
    use std::sync::Arc;

    use crate::toys::{
        account, at, command, cover, fact, handle, opened, payloads, record, refused, registry,
        Account, AccountCmd, AccountEvent, AccountFact,
    };

    fn payment(cents: i64, external_id: &str) -> ReferenceBook {
        fact(
            cover("account", 1),
            AccountFact::PaymentReceived(cents).to_any(),
            external_id,
        )
    }

    #[test]
    fn ingest_gets_a_read_only_context() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 0);

        let handled = record::<Account>(&store, &registry, payment(70, "pi_7"), &at(40)).unwrap();
        assert_eq!(
            payloads::<AccountEvent>(&handled.books()),
            [AccountEvent::Received(account::Received {
                cents: 70,
                external_id: "pi_7".to_string(),
                recorded_seconds: 40,
                rules_version: "v2".to_string(),
                matched: true,
            })],
            "the context's recorded_at, source and rules version, copied by the toy"
        );
        let meta = handled.books()[0].pages[0].meta.clone().unwrap();
        let Some(crate::v1::event_meta::Causation::Fact(cause)) = meta.causation else {
            panic!("a fact's cause: {:?}", meta.causation);
        };
        assert_eq!(cause.fact_id, Some(ids::external_fact_id("pi_7")));
        assert_eq!(
            cause.provenance,
            Some(crate::v1::fact_cause::Provenance::External(
                crate::toys::origin("pi_7")
            ))
        );
    }

    #[test]
    fn a_fact_is_never_refused() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();

        // The account was never opened: a Deposit command would be refused.
        let handled = record::<Account>(&store, &registry, payment(70, "pi_8"), &at(40)).unwrap();
        let [AccountEvent::Received(received)] = &payloads::<AccountEvent>(&handled.books())[..]
        else {
            panic!("one event");
        };
        assert!(!received.matched, "recorded as unmatched");
        let answer = handle::<Account>(
            &store,
            &registry,
            command(cover("account", 1), AccountCmd::Deposit(70).to_any()),
            &at(41),
        )
        .unwrap();
        refused(answer); // where the command is refused
    }

    #[test]
    fn a_fact_is_stamped_at_the_head() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        opened(&store, &registry, 1, 0);
        let handled = record::<Account>(&store, &registry, payment(1, "pi_9"), &at(40)).unwrap();
        assert_eq!(handled.books()[0].pages[0].plain_sequence(), 2);
    }
}

mod tx {
    //! What a decide reads through its `Tx`: a probe aggregate records every
    //! accessor into its event, reached as a policy's target so it has a
    //! causation too.
    use crate::toys::prelude::*;
    use crate::Settings;
    use std::sync::Arc;

    use std::convert::Infallible;

    use crate::toys::{Toy, ToyCtx};
    use crate::v1::Uuid;
    use crate::{
        ids, pack, Aggregate, Decoder, Kernel, MemoryDeadLetters, Payload, PayloadError, Policy,
        Registry, State, Upcaster,
    };

    use crate::toys::{
        accepted, at, command, command_id, correlation, cover, handle, opened, Account, AccountCmd,
        Edit,
    };
    use crate::v1::CommandBook;

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ProbeState {
        #[prost(uint32, tag = "1")]
        pub bumps: u32,
    }

    impl prost::Name for ProbeState {
        const NAME: &'static str = "ProbeState";
        const PACKAGE: &'static str = "toy.probe.v1";
    }

    /// What decide saw.
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Probed {
        #[prost(string, tag = "1")]
        pub rules_version: String,
        #[prost(string, tag = "2")]
        pub aggregate: String,
        #[prost(int64, tag = "3")]
        pub recorded_seconds: i64,
        #[prost(bytes = "vec", tag = "4")]
        pub command_id: Vec<u8>,
        #[prost(bytes = "vec", tag = "5")]
        pub correlation_id: Vec<u8>,
        #[prost(uint64, optional, tag = "6")]
        pub causation: Option<u64>,
        #[prost(uint64, tag = "7")]
        pub first: u64,
        #[prost(uint64, tag = "8")]
        pub next: u64,
        #[prost(uint64, tag = "9")]
        pub emitted: u64,
        #[prost(uint32, tag = "10")]
        pub bumps_seen: u32,
        #[prost(uint32, tag = "11")]
        pub bumps_committed: u32,
        #[prost(bytes = "vec", tag = "12")]
        pub root: Vec<u8>,
        #[prost(uint64, tag = "13")]
        pub emitted_before: u64,
        #[prost(bool, tag = "14")]
        pub had_prior_events: bool,
        #[prost(uint64, optional, tag = "15")]
        pub expected_sequence: Option<u64>,
    }

    impl prost::Name for Probed {
        const NAME: &'static str = "Probed";
        const PACKAGE: &'static str = "toy.probe.v1";
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Bumped {}

    impl prost::Name for Bumped {
        const NAME: &'static str = "Bumped";
        const PACKAGE: &'static str = "toy.probe.v1";
    }

    /// The probe's one command.
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Probe {}

    impl prost::Name for Probe {
        const NAME: &'static str = "Probe";
        const PACKAGE: &'static str = "toy.probe.cmd.v1";
    }

    impl State for ProbeState {
        type Anchor = Self;

        fn snapshot(&self) -> Option<Self> {
            Some(self.clone())
        }

        fn restore(&mut self, anchor: Self) -> Result<(), coded_diagnostic::Report> {
            *self = anchor;
            Ok(())
        }
    }

    #[derive(Clone, PartialEq, Debug)]
    pub enum ProbeEvent {
        Bumped,
        Probed(Box<Probed>),
    }

    impl Payload for ProbeEvent {
        fn to_message(&self) -> crate::Message {
            crate::Message::new(crate::Payload::to_any(self).type_url, self.clone())
        }

        fn to_any(&self) -> crate::Any {
            match self {
                ProbeEvent::Bumped => pack(&Bumped {}),
                ProbeEvent::Probed(p) => pack(p.as_ref()),
            }
        }

        fn from_any(any: &crate::Any) -> Result<Self, PayloadError> {
            Decoder::new()
                .on::<Bumped>(|_| ProbeEvent::Bumped)
                .on::<Probed>(|p| ProbeEvent::Probed(Box::new(p)))
                .decode(any)
        }

        fn type_urls() -> Vec<String> {
            vec![
                "/toy.probe.v1.Bumped".to_string(),
                "/toy.probe.v1.Probed".to_string(),
            ]
        }
    }

    impl Payload for Probe {
        fn to_message(&self) -> crate::Message {
            crate::Message::new(crate::Payload::to_any(self).type_url, self.clone())
        }

        fn to_any(&self) -> crate::Any {
            pack(self)
        }

        fn from_any(any: &crate::Any) -> Result<Self, PayloadError> {
            Decoder::new().on::<Probe>(|p| p).decode(any)
        }

        fn type_urls() -> Vec<String> {
            vec!["/toy.probe.cmd.v1.Probe".to_string()]
        }
    }

    pub struct ProbeAggregate;

    impl Aggregate for ProbeAggregate {
        type State = ProbeState;
        type Command = Probe;
        type Fact = Infallible;
        type Event = ProbeEvent;
        type Rejection = Infallible;

        const NAME: &'static str = "probe";

        fn apply(s: &mut ProbeState, e: &ProbeEvent, _: &crate::PageContext<'_>) {
            if let ProbeEvent::Bumped = e {
                s.bumps += 1;
            }
        }
    }

    impl crate::toys::Declared for ProbeAggregate {
        const RULES_VERSION: &'static str = "p7";
        fn commands() -> Vec<crate::v1::CommandDescriptor> {
            crate::toys::toy_commands::<Self>()
        }
    }

    impl Toy for ProbeAggregate {
        fn decide(
            _: &Probe,
            state: &ProbeState,
            ctx: &ToyCtx<'_, Self>,
        ) -> Result<Vec<ProbeEvent>, Infallible> {
            let probed = Probed {
                rules_version: ctx.rules_version.to_string(),
                aggregate: ctx.stream.aggregate.clone(),
                root: (ctx.stream.root.as_ref()).map_or_else(Vec::new, |root| root.value.to_vec()),
                recorded_seconds: ctx.recorded_at.seconds,
                command_id: ctx.command_id.value.to_vec(),
                correlation_id: ctx.correlation_id.value.to_vec(),
                causation: None,
                first: ctx.head,
                next: ctx.head + 1,
                emitted: 1,
                bumps_seen: state.bumps + 1,
                bumps_committed: state.bumps,
                emitted_before: 0,
                had_prior_events: ctx.had_prior_events,
                expected_sequence: ctx.expected_sequence,
            };
            Ok(vec![
                ProbeEvent::Bumped,
                ProbeEvent::Probed(Box::new(probed)),
            ])
        }
    }

    fn probe_root() -> Uuid {
        ids::compute_root("probe", "one").unwrap()
    }

    /// Every account event → the probe.
    struct Probing;

    impl Policy for Probing {
        type Sources = Account;
        fn on_event(
            &self,
            _: &crate::markup::Received<'_>,
            _: &crate::markup::PolicyContext,
        ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
            Ok(Some(
                crate::markup::Commands::<ProbeAggregate>::none()
                    .send(probe_root(), &Probe {})
                    .into_outputs(),
            ))
        }
    }

    impl crate::toys::DeclaredPolicy for Probing {
        const NAME: &'static str = "probing";
        const SENDS: &'static [crate::markup::TypeName] = &[crate::markup::TypeName::of::<Probe>()];
    }

    fn registry() -> Registry {
        let mut registry = Registry::new();
        registry
            .register::<Account>(
                crate::toys::generated::<Account>(),
                Upcaster::new("u", "account"),
                crate::toys::handlers::<crate::toys::Account>(),
            )
            .unwrap();
        registry
            .register::<ProbeAggregate>(
                crate::toys::generated::<ProbeAggregate>(),
                Upcaster::new("u", "probe"),
                crate::toys::handlers::<ProbeAggregate>(),
            )
            .unwrap();
        registry
    }

    fn probes(books: &[crate::v1::EventBook]) -> Vec<Probed> {
        let probe: Vec<_> = books
            .iter()
            .filter(|b| b.cover.as_ref().is_some_and(|c| c.aggregate == "probe"))
            .cloned()
            .collect();
        crate::toys::payloads::<ProbeEvent>(&probe)
            .into_iter()
            .filter_map(|e| match e {
                ProbeEvent::Probed(p) => Some(*p),
                ProbeEvent::Bumped => None,
            })
            .collect()
    }

    /// The probe stream's events as `store` holds them, one book.
    fn probe_book(store: &MemoryStore) -> Vec<crate::v1::EventBook> {
        vec![crate::v1::EventBook {
            cover: Some(probe_cover()),
            pages: pages(store, &probe_cover()),
            ..crate::v1::EventBook::default()
        }]
    }

    /// A policy's step decides on the bus (decision 14.171), at the
    /// host's instant the bus sampled for it: decide reads the rules
    /// version, the stream, that instant and the ids the reaction derives.
    #[test]
    fn decide_reads_the_rules_version_the_stream_the_instant_and_the_ids() {
        let plain = Arc::new(registry());
        let mut registry = registry();
        registry.declared_policy(Probing).unwrap();
        let registry = Arc::new(registry);
        let log = Arc::new(MemoryDeadLetters::new());
        let clock = Arc::new(crate::toys::Clock::at(50));
        let kernel = crate::Driven::new(Kernel::new(
            Settings::new(registry.clone())
                .log_with(log.clone())
                .time_with(clock.clone()),
        ));
        let store = MemoryStore::new();
        opened(&store, &plain, 1, 0);
        crate::toys::caught_up(&store, &registry, &cover("account", 1));
        let book = command(cover("account", 1), AccountCmd::Deposit(5).to_any())
            .id(3)
            .correlated(6);
        kernel
            .handle::<Account, _>(&store, book, &at(50))
            .ready()
            .unwrap();
        let trigger = crate::v1::EventRef {
            stream: Some(cover("account", 1)),
            sequence: Some(crate::v1::Sequence::at(2)),
        };
        assert_eq!(
            probes(&probe_book(&store)),
            [Probed {
                rules_version: "p7".to_string(),
                aggregate: "probe".to_string(),
                root: probe_root().value.to_vec(),
                recorded_seconds: 50,
                command_id: ids::reaction_id(&trigger, "probing", 0)
                    .unwrap()
                    .value
                    .to_vec(),
                correlation_id: crate::toys::correlation(6).value.to_vec(),
                causation: None,
                first: 0,
                next: 1,
                emitted: 1,
                bumps_seen: 1,
                bumps_committed: 0,
                emitted_before: 0,
                had_prior_events: false,
                expected_sequence: None,
            }]
        );

        // Again: the probe stream is at 2 now, and decide sees its state.
        let book = command(cover("account", 1), AccountCmd::Deposit(5).to_any()).id(4);
        clock.set(51);
        kernel
            .handle::<Account, _>(&store, book, &at(51))
            .ready()
            .unwrap();
        let probed = &probes(&probe_book(&store))[1];
        assert_eq!((probed.first, probed.next), (2, 3));
        assert_eq!((probed.bumps_committed, probed.bumps_seen), (1, 2));
        assert_eq!(
            probed.correlation_id,
            crate::toys::command_id(4).value.to_vec()
        );
    }

    /// The probe's one stream.
    fn probe_cover() -> crate::v1::Cover {
        crate::v1::Cover {
            aggregate: "probe".to_string(),
            root: Some(probe_root()),
            edition: None,
        }
    }

    /// What the probe saw deciding `book`, a client's command, at
    /// `seconds`.
    fn probed(
        store: &MemoryStore,
        registry: &Arc<Registry>,
        book: CommandBook,
        seconds: i64,
    ) -> Probed {
        let answer = handle::<ProbeAggregate>(store, registry, book, &at(seconds)).unwrap();
        probes(&accepted(answer).books()).remove(0)
    }

    /// The stream (its aggregate and root), the command's id and its
    /// correlation, as a client sent them, reach the handler.
    #[test]
    fn the_stream_command_id_and_correlation_reach_the_handler() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        let book = command(probe_cover(), Probe {}.to_any())
            .id(2)
            .correlated(12);
        let seen = probed(&store, &registry, book, 5);
        assert_eq!(
            (seen.aggregate.as_str(), seen.root),
            ("probe", probe_root().value.to_vec())
        );
        assert_eq!(seen.command_id, command_id(2).value.to_vec());
        assert_eq!(seen.correlation_id, correlation(12).value.to_vec());
    }

    /// A handler reads the router's context: the next sequence, whether
    /// the stream has history, and the expected sequence its client sent
    /// the command with.
    #[test]
    fn a_handler_receives_the_context() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        let probe = |id: u128| command(probe_cover(), Probe {}.to_any()).id(id);
        let context = |seen: Probed| (seen.first, seen.had_prior_events, seen.expected_sequence);
        assert_eq!(
            context(probed(&store, &registry, probe(1), 1)),
            (0, false, None),
            "a new stream"
        );
        assert_eq!(
            context(probed(&store, &registry, probe(2), 2)),
            (2, true, None),
            "a stream with history: the first probe's two events"
        );
        assert_eq!(
            context(probed(&store, &registry, probe(3).expecting(4), 3)),
            (4, true, Some(4)),
            "sent at the head it read"
        );
    }

    /// Each probe event → the ledger, so many cents: the probe emits two
    /// per command, so this sets off two sibling steps, two deep.
    struct ProbeToLedger(i64);

    impl Policy for ProbeToLedger {
        type Sources = ProbeAggregate;
        fn on_event(
            &self,
            _: &crate::markup::Received<'_>,
            ctx: &crate::markup::PolicyContext,
        ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
            let record = crate::toys::ledger::Record {
                source_sequence: crate::toys::trigger_sequence(ctx),
                cents: self.0,
            };
            Ok(Some(
                crate::markup::Commands::<crate::toys::Ledger>::none()
                    .send(crate::toys::ledger_root(), &record)
                    .into_outputs(),
            ))
        }
    }

    impl crate::toys::DeclaredPolicy for ProbeToLedger {
        const NAME: &'static str = "probe-to-ledger";
        const SENDS: &'static [crate::markup::TypeName] =
            &[crate::markup::TypeName::of::<crate::toys::ledger::Record>()];
    }

    /// The registry of a chain two steps deep: the account, the probe,
    /// then the ledger, `cents` each.
    fn two_deep(cents: i64) -> crate::Registry {
        let mut registry = registry();
        registry.declared_policy(Probing).unwrap();
        registry.declared_policy(ProbeToLedger(cents)).unwrap();
        registry
            .register::<crate::toys::Ledger>(
                crate::toys::generated::<crate::toys::Ledger>(),
                Upcaster::new("u", "ledger"),
                crate::toys::handlers::<crate::toys::Ledger>(),
            )
            .unwrap();
        registry
    }

    /// A chain two steps deep, each step committed, settles; a step two
    /// deep that fails is reported at the step that failed, and the steps
    /// before it stand.
    #[test]
    fn a_two_deep_chain_reports_a_failure_at_the_step_that_failed() {
        let plain = Arc::new(registry());
        let registry = Arc::new(two_deep(1));
        let log = Arc::new(MemoryDeadLetters::new());
        let store = MemoryStore::new();
        opened(&store, &plain, 1, 0);
        crate::toys::caught_up(&store, &registry, &cover("account", 1));
        let deposit = || command(cover("account", 1), AccountCmd::Deposit(5).to_any()).id(3);

        let kernel = crate::Driven::new(Kernel::new(
            Settings::new(registry.clone()).log_with(log.clone()),
        ));
        kernel
            .handle::<Account, _>(&store, deposit(), &at(50))
            .ready()
            .unwrap();
        let probe = crate::v1::Cover {
            aggregate: "probe".to_string(),
            root: Some(probe_root()),
            edition: None,
        };
        assert_eq!(
            pages(&store, &probe).len(),
            2,
            "the probe step's two events"
        );
        let ledger = crate::v1::Cover {
            aggregate: "ledger".to_string(),
            root: Some(crate::toys::ledger_root()),
            edition: None,
        };
        assert_eq!(
            pages(&store, &ledger).len(),
            2,
            "then the ledger, once per probe event"
        );

        // Too large for the ledger, which refuses it, and the policy does
        // not translate: its bug, two deep.
        let registry = Arc::new(two_deep(crate::toys::LEDGER_LIMIT + 1));
        let store = MemoryStore::new();
        opened(&store, &plain, 1, 0);
        crate::toys::caught_up(&store, &registry, &cover("account", 1));
        let reports = crate::toys::Reports::new();
        let refusing = crate::Driven::new(Kernel::new(
            Settings::new(registry.clone()).log_with(log.clone()),
        ))
        .told(reports.told());
        let handled = refusing
            .handle::<Account, _>(&store, deposit(), &at(50))
            .ready();
        assert!(handled.is_ok(), "the call's own answer: {handled:?}");
        let failed = reports.failed();
        let at: Vec<_> = (failed.iter())
            .map(|f| (f.subscription.as_str(), f.stream.clone(), f.sequence))
            .collect();
        let probe = probe_cover();
        assert_eq!(
            at,
            [
                ("probe-to-ledger", probe.clone(), Some(0)),
                ("probe-to-ledger", probe, Some(1)),
            ],
            "two deep: at each probe event"
        );
        assert!(
            (failed.iter()).all(|f| coded_diagnostic::Diagnostic::code(&f.cause)
                == "ANGZARR_REASON_NO_REFUSAL_HANDLER"),
            "{failed:?}"
        );
        assert_eq!(
            streams(&store).len(),
            2,
            "the account's and the probe's commits stand; the ledger refused"
        );
        assert_eq!(refusing.registry().catalog().aggregates().count(), 3);
    }
}

mod applier {
    //! An applier reads where each event sits (its `PageContext`): a
    //! decision's own events are folded, at decide time, with the metadata
    //! the kernel stores them with, so the state decided is the state
    //! replayed.
    use std::cell::RefCell;
    use std::convert::Infallible;
    use std::sync::Arc;

    use crate::angzarr_router::aggregate::Emit;
    use crate::toys::prelude::*;
    use crate::toys::{accepted, at, command, cover, handle, Edit};
    use crate::v1::EventMeta;
    use crate::{
        pack, Aggregate, Decoder, Payload, PayloadError, Registry, State, Stream, Upcaster,
    };

    /// The badge's anchor: it takes no snapshots.
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct BadgeAnchor {}

    impl prost::Name for BadgeAnchor {
        const NAME: &'static str = "BadgeAnchor";
        const PACKAGE: &'static str = "toy.badge.v1";
    }

    /// The badge's one command.
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Issue {}

    impl prost::Name for Issue {
        const NAME: &'static str = "Issue";
        const PACKAGE: &'static str = "toy.badge.cmd.v1";
    }

    /// The badge's one event.
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Issued {}

    impl prost::Name for Issued {
        const NAME: &'static str = "Issued";
        const PACKAGE: &'static str = "toy.badge.v1";
    }

    impl Payload for Issue {
        fn to_message(&self) -> crate::Message {
            crate::Message::new(crate::Payload::to_any(self).type_url, self.clone())
        }

        fn to_any(&self) -> crate::Any {
            pack(self)
        }

        fn from_any(any: &crate::Any) -> Result<Self, PayloadError> {
            Decoder::new().on::<Issue>(|i| i).decode(any)
        }

        fn type_urls() -> Vec<String> {
            vec!["/toy.badge.cmd.v1.Issue".to_string()]
        }
    }

    impl Payload for Issued {
        fn to_message(&self) -> crate::Message {
            crate::Message::new(crate::Payload::to_any(self).type_url, self.clone())
        }

        fn to_any(&self) -> crate::Any {
            pack(self)
        }

        fn from_any(any: &crate::Any) -> Result<Self, PayloadError> {
            Decoder::new().on::<Issued>(|i| i).decode(any)
        }

        fn type_urls() -> Vec<String> {
            vec!["/toy.badge.v1.Issued".to_string()]
        }
    }

    /// Each folded event's sequence and metadata, the decision's own
    /// events' included.
    #[derive(Clone, Default, PartialEq, Debug)]
    pub struct Seen(Vec<(u64, Option<EventMeta>)>);

    impl State for Seen {
        type Anchor = BadgeAnchor;
    }

    /// An aggregate whose applier keeps where each event sits.
    pub struct Badge;

    impl Aggregate for Badge {
        type State = Seen;
        type Command = Issue;
        type Fact = Infallible;
        type Event = Issued;
        type Rejection = Infallible;

        const NAME: &'static str = "badge";

        fn apply(seen: &mut Seen, _: &Issued, page: &crate::PageContext<'_>) {
            seen.0.push((page.sequence.sequence, page.meta.cloned()));
        }
    }

    impl crate::toys::Declared for Badge {
        const RULES_VERSION: &'static str = "b1";
        fn commands() -> Vec<crate::v1::CommandDescriptor> {
            crate::toys::toy_commands::<Self>()
        }
    }

    thread_local! {
        /// Each badge state a continuation step ran on: the working state
        /// of the decision being made, its own event folded.
        static DECIDED: RefCell<Vec<Seen>> = const { RefCell::new(Vec::new()) };
    }

    /// The badge, its `Issue` handler on the router's table: one event,
    /// then a continuation step keeping the state it runs on
    /// ([`DECIDED`]).
    fn registry() -> Registry {
        let mut registry = Registry::new();
        registry
            .register::<Badge>(
                crate::toys::generated::<Badge>(),
                Upcaster::new("u", "badge"),
                |table| {
                    table.on_command("toy.badge.cmd.v1.Issue", |_, _, _| {
                        Ok(Emit::of([Issued {}.to_any()]).then(|seen: &Seen, _| {
                            DECIDED.with(|decided| decided.borrow_mut().push(seen.clone()));
                            Ok(Emit::none())
                        }))
                    })
                },
            )
            .unwrap();
        registry
    }

    /// An applier reads each event's sequence and metadata as stored, the
    /// decision's own event's included: at decide time it reads the
    /// metadata the kernel stamps it with, so the state a continuation
    /// step decides on is the state replayed.
    #[test]
    fn an_applier_reads_where_each_event_sits() {
        let registry = Arc::new(registry());
        let store = MemoryStore::new();
        let badge = cover("badge", 1);
        let issue = |id: u128| command(badge.clone(), Issue {}.to_any()).id(id);
        for id in 1..=2 {
            accepted(handle::<Badge>(&store, &registry, issue(id), &at(id as i64)).unwrap());
        }
        DECIDED.with(|decided| decided.borrow_mut().clear());
        accepted(handle::<Badge>(&store, &registry, issue(3), &at(3)).unwrap());
        let stored = pages(&store, &badge);
        let decided = DECIDED.with(|decided| decided.take());
        assert_eq!(decided.len(), 1, "one continuation ran");
        let (sequence, meta) = decided[0].0.last().cloned().unwrap();
        assert_eq!(sequence, 2);
        assert_eq!(
            meta.as_ref().and_then(|meta| meta.recorded_at),
            stored[2].meta.as_ref().and_then(|meta| meta.recorded_at),
            "the applier reads, at decide time, the recorded_at stored"
        );
        assert_eq!(meta, stored[2].meta, "and the whole metadata stored");
        let replayed = Stream::<Badge>::replay(badge.clone(), &stored, &registry)
            .ready()
            .unwrap();
        let wheres: Vec<_> = (stored.iter())
            .map(|page| (page.plain_sequence(), page.meta.clone()))
            .collect();
        assert_eq!(replayed.state().0, wheres, "replay reads them as stored");
        assert_eq!(
            &decided[0],
            replayed.state(),
            "the state decided is the state replayed"
        );
    }
}
