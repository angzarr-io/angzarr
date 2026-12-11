//! The scaffold, split so the user never edits a generated file and a run
//! never rewrites the user's: per component its interface (a trait over the
//! domain types) in the generated domain layer, and its implementation, the
//! user's, written once (`angzarr scaffold rust`) and never overwritten,
//! `--missing` adding the required methods it lacks; and the adapters, the
//! CLI's, regenerated every build, carrying angzarr-embedded's markup and
//! delegating to the interface. Pinned by golden files
//! (`tests/golden/rust/buyin`, `tests/golden/buyin.adapters.rs`); that the
//! adapters compile against angzarr-embedded is angzarr-build's
//! `tests/local.rs`.

mod common;

use angzarr_codegen::{
    CodegenError, Existing, Notes, Owner, ScaffoldFile, UseError, adapters, complete,
    markup_domain, scaffold,
};
use common::*;

const GOLDEN: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden");

/// The buy-in project's scaffold.
fn buyin() -> Vec<ScaffoldFile> {
    scaffold(&descriptors(BUYIN), BUYIN).unwrap()
}

/// The domain layer of `files`' one package, its interfaces in it.
fn layer(files: &[&str], package: &str) -> String {
    markup_domain(&descriptors(files), files, &[(package, "crate::wire")])
        .unwrap()
        .into_iter()
        .find(|g| g.package == package)
        .map(|g| g.source)
        .unwrap_or_else(|| panic!("no layer of {package}"))
}

/// The buy-in's domain layer.
fn buyin_layer() -> String {
    layer(BUYIN, "buyin.v1")
}

fn file_at<'a>(files: &'a [ScaffoldFile], path: &str) -> &'a ScaffoldFile {
    files
        .iter()
        .find(|f| f.path == path)
        .unwrap_or_else(|| panic!("no {path}: {files:#?}"))
}

/// `actual`, against the golden file at `path` under `tests/golden`;
/// `ANGZARR_BLESS=1` rewrites the golden file instead.
fn golden(path: &str, actual: &str) {
    let path = format!("{GOLDEN}/{path}");
    if std::env::var_os("ANGZARR_BLESS").is_some() {
        std::fs::write(&path, actual).unwrap();
        return;
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_else(|_| panic!("no {path}"));
    assert_eq!(actual, expected, "{path}");
}

#[test]
fn test_scaffold_writes_an_implementation_per_component_and_reports_the_old_interface() {
    let mut placed: Vec<(String, String, Owner)> = buyin()
        .into_iter()
        .map(|f| (f.component, f.path, f.owner))
        .collect();
    placed.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    let at = |c: &str, p: &str, o: Owner| (c.to_string(), p.to_string(), o);
    assert_eq!(
        placed,
        [
            at("buyin.v1.BuyInState", "buy_in_state.rs", Owner::Obsolete),
            at("buyin.v1.BuyInState", "default_buy_in.rs", Owner::User),
            at(
                "buyin.v1.BuyInWalletPolicy",
                "buy_in_wallet_policy.rs",
                Owner::Obsolete
            ),
            at(
                "buyin.v1.BuyInWalletPolicy",
                "default_buy_in_wallet_policy.rs",
                Owner::User
            ),
            at(
                "buyin.v1.WalletBuyInPolicy",
                "default_wallet_buy_in_policy.rs",
                Owner::User
            ),
            at(
                "buyin.v1.WalletBuyInPolicy",
                "wallet_buy_in_policy.rs",
                Owner::Obsolete
            ),
            at("buyin.v1.WalletState", "default_wallet.rs", Owner::User),
            at("buyin.v1.WalletState", "wallet_state.rs", Owner::Obsolete),
        ]
    );
}

#[test]
fn test_scaffold_matches_the_golden_files() {
    for f in buyin().iter().filter(|f| f.owner == Owner::User) {
        golden(&format!("rust/buyin/{}", f.path), &f.source);
    }
}

/// Each component's interface is the domain layer's: the trait the
/// adapter delegates to and the implementation implements, generated with
/// the protos.
#[test]
fn test_the_interfaces_are_the_domain_layers() {
    let layer = buyin_layer();
    for name in ["BuyIn", "Wallet", "BuyInWalletPolicy", "WalletBuyInPolicy"] {
        // Over the implementation itself: its emits and its outputs.
        assert!(
            layer.contains(&format!("pub trait {name}: Sized +")),
            "{name}:\n{layer}"
        );
    }
    golden("buyin.domain.rs", &layer);
    // Each carries the allowance its handlers' `Failed` needs, so no crate
    // implementing it does at the trait's include site.
    assert_eq!(
        layer
            .matches("#[allow(clippy::result_large_err)]\npub trait ")
            .count(),
        4,
        "{layer}"
    );
}

/// A user file imports nothing from the runtime directly: its context and
/// error types come through `crate::domain`, and no code line names the
/// runtime's crates, nor its markup.
#[test]
fn test_the_users_files_import_nothing_from_the_runtime_directly() {
    for f in buyin() {
        let code: Vec<&str> = f
            .source
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect();
        for line in &code {
            for runtime in [
                "angzarr_embedded",
                "angzarr_",
                "#[on_",
                "#[handles",
                "#[policy",
            ] {
                assert!(
                    !line.contains(runtime),
                    "{} names {runtime}: {line}",
                    f.path
                );
            }
            if let Some(path) = line.trim_start().strip_prefix("use ") {
                assert!(path.starts_with("crate::"), "{} imports {path}", f.path);
            }
        }
    }
}

/// An aggregate's snapshot methods, which its interface offers and does
/// not require: reported optional where its scaffold's configuration
/// selects neither.
fn snapshots() -> Vec<String> {
    ["snapshot", "restore"].map(String::from).to_vec()
}

/// `text` without whitespace, and without the trailing comma rustfmt puts
/// before a closing parenthesis: signatures compare whatever way they wrap.
fn flat(text: &str) -> String {
    text.replace([' ', '\n'], "").replace(",)", ")")
}

/// The interface of the policy `name`, from its trait to the next.
fn policy_trait<'a>(source: &'a str, name: &str) -> &'a str {
    let start = source
        .find(&format!("pub trait {name}: Sized"))
        .unwrap_or_else(|| panic!("no trait {name}:\n{source}"));
    let rest = &source[start..];
    &rest[..rest.find("\n}\n").map_or(rest.len(), |end| end + 3)]
}

#[test]
fn test_every_implementation_body_is_todo_and_every_parameter_unused() {
    for f in buyin().iter().filter(|f| f.path.starts_with("default_")) {
        let file = syn::parse_file(&f.source).unwrap();
        let imp = file
            .items
            .iter()
            .find_map(|i| match i {
                syn::Item::Impl(imp) if imp.trait_.is_some() => Some(imp),
                _ => None,
            })
            .expect("the trait impl");
        for f in methods(imp) {
            assert_eq!(text(&f.block), "{todo!()}");
            for input in &f.sig.inputs {
                if let syn::FnArg::Typed(t) = input {
                    assert!(text(&t.pat).starts_with('_'), "{}", text(&f.sig));
                }
            }
        }
    }
}

#[test]
fn test_an_interface_takes_a_fact_as_fact_and_a_command_as_cmd() {
    let source = buyin_layer();
    assert!(
        flat(&source).contains(&flat(
            "fn hold_lost(&self, fact: &HoldLost, ctx: &Context) -> Result<HoldLostEmits, Bug>;"
        )),
        "a fact fails only with a Bug:\n{source}"
    );
    assert!(
        flat(&source).contains(&flat(
            "fn record_held(&self, cmd: &RecordHeld, ctx: &Context) -> Result<RecordHeldEmits<Self>, Failed<BuyInRefused>>;"
        )),
        "{source}"
    );
}

/// A policy sending a command that can refuse has ONE required `refused`
/// callback: the command refused (the choice of the sent commands that can
/// refuse), the refusal (the choice of their refusal messages) and the
/// refused answer, answering `Outputs` over its refusal marker (anything
/// its sends lists) or a Bug, never declining (decisions 14.89, 14.126,
/// 14.140; C-0612).
#[test]
fn test_a_policys_interface_requires_its_one_refusal_callback() {
    let source = buyin_layer();
    let buy_in_wallet = policy_trait(&source, "BuyInWalletPolicy");
    assert!(
        flat(buy_in_wallet).contains(&flat(
            "fn refused(&self, command: BuyInWalletPolicyCommand, refusal: BuyInWalletPolicyRefusal, ctx: &Refused) -> Result<Outputs<BuyInWalletPolicyRefusalSends>, Bug>;"
        )),
        "{buy_in_wallet}"
    );
    assert!(!source.contains("Ok(None)"), "{source}");
    // One callback, not one per command.
    for policy in ["BuyInWalletPolicy", "WalletBuyInPolicy"] {
        let interface = policy_trait(&source, policy);
        assert_eq!(interface.matches("fn refused(").count(), 1, "{interface}");
        assert!(!interface.contains("_refused("), "{interface}");
    }
    let wallet_buy_in = policy_trait(&source, "WalletBuyInPolicy");
    assert!(
        flat(wallet_buy_in).contains(&flat(
            "fn refused(&self, command: WalletBuyInPolicyCommand, refusal: WalletBuyInPolicyRefusal, ctx: &Refused) -> Result<Outputs<WalletBuyInPolicyRefusalSends>, Bug>;"
        )),
        "{wallet_buy_in}"
    );
}

/// The refusal a policy is handed is a choice with one arm per refusal
/// message the commands it SENDS name, each once (typed only, decision
/// 14.95; narrowed to the sends, 14.126); a callback matching it is
/// exhaustive, so a missing arm does not compile. The command refused is
/// the choice of exactly those commands. The target's other commands, and
/// a target none of whose commands can refuse, add nothing.
#[test]
fn test_the_refusal_choice_has_one_arm_per_refusal_message_of_the_sent_commands() {
    let source = buyin_layer();
    let file = syn::parse_file(&source).unwrap();
    let arms = |name: &str| -> Vec<String> {
        file.items
            .iter()
            .find_map(|i| match i {
                syn::Item::Enum(e) if e.ident == name => {
                    Some(e.variants.iter().map(|v| v.ident.to_string()).collect())
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("no enum {name}:\n{source}"))
    };
    // It sends Hold (refusing InsufficientFunds), never Deposit (refusing
    // DepositRefused), and a fact, never refused.
    assert_eq!(arms("BuyInWalletPolicyCommand"), ["Hold"]);
    assert_eq!(arms("BuyInWalletPolicyRefusal"), ["InsufficientFunds"]);
    // The wallet's policy sends RecordHeld, refusing BuyInRefused.
    assert_eq!(arms("WalletBuyInPolicyRefusal"), ["BuyInRefused"]);
    // No choice of a target's refusals.
    for absent in ["WalletStateRefusal", "BuyInStateRefusal"] {
        assert!(
            !source.contains(&format!("enum {absent}")),
            "{absent}:\n{source}"
        );
    }
    // A choice built of its types and read from the refused answer.
    assert!(
        flat(&source).contains(&flat(
            "pub fn read(refused: &Refused) -> Result<(BuyInWalletPolicyCommand, BuyInWalletPolicyRefusal), Bug>"
        )),
        "{source}"
    );
    // The answer always holds the typed refusal (`Refused::refusal_object`
    // is the packed object, never absent): one that is none of the
    // choice's arms is the bug, not a missing one.
    assert!(
        flat(&source).contains(&flat(
            "let refusal = BuyInWalletPolicyRefusal::from_any(refused.refusal_object()).map_err(|_| Bug::new(\"refusal-unknown\"))?;"
        )),
        "{source}"
    );
    assert!(!source.contains("refusal-without-object"), "{source}");
}

/// The implementation is created with its one refusal callback, a
/// `todo!()`: it is required, never optional (decisions 14.89, 14.99).
#[test]
fn test_scaffold_writes_the_one_refused_method_of_the_policy() {
    let files = buyin();
    let implementation = file_at(&files, "default_buy_in_wallet_policy.rs");
    let source = &implementation.source;
    assert!(
        flat(source).contains(&flat(
            "fn refused(&self, _command: BuyInWalletPolicyCommand, _refusal: BuyInWalletPolicyRefusal, _ctx: &Refused) -> Result<Outputs<BuyInWalletPolicyRefusalSends>, Bug> { todo!() }"
        )),
        "{source}"
    );
    assert_eq!(source.matches("fn refused(").count(), 1, "{source}");
    assert!(implementation.optional.is_empty());
    assert!(implementation.selected.is_empty());
}

/// A target that cannot refuse needs no path (C-0861): no refusal choice,
/// no callback in the policy's interface, nor `on_refused` in its
/// adapter; a target that can has both.
#[test]
fn test_a_target_that_cannot_refuse_has_no_refusal_choice_or_callback() {
    const UNREFUSED: &[&str] = &["unrefused/v1/unrefused.proto"];
    let source = layer(UNREFUSED, "unrefused.v1");
    assert!(
        source.contains("pub trait OrderToInventoryPolicy: Sized +"),
        "{source}"
    );
    assert!(!source.contains("Refusal {"), "{source}");
    assert!(!source.contains("fn refused("), "{source}");
    assert!(!source.contains("fn read("), "{source}");
    let adapters = adapters(&descriptors(UNREFUSED), UNREFUSED, &[]).unwrap();
    assert!(!adapters.contains("on_refused"), "{adapters}");
    assert!(!adapters.contains("Refused"), "{adapters}");
    let files = scaffold(&descriptors(UNREFUSED), UNREFUSED).unwrap();
    let implementation = &file_at(&files, "default_order_to_inventory_policy.rs").source;
    assert!(!implementation.contains("fn refused("), "{implementation}");
    // The contrast: the buy-in policies each send a command that refuses.
    let buyin = adapters_of_buyin();
    assert_eq!(buyin.matches("fn on_refused(").count(), 2, "{buyin}");
}

fn adapters_of_buyin() -> String {
    adapters(&descriptors(BUYIN), BUYIN, &[]).unwrap()
}

// --------------------------------------------------------------- blackjack

#[test]
fn test_an_interface_of_one_file_finds_its_policies_owners_and_events_elsewhere() {
    // policies.proto alone is scaffolded: the table and the player owning
    // the policies' aggregates, and the events they react to, are declared in
    // other files, as the domain layer's interfaces are.
    const POLICIES: &str = "io/angzarr/examples/v1/policies.proto";
    let files = scaffold(&descriptors(BLACKJACK), &[POLICIES]).unwrap();
    file_at(&files, "default_player_table_policy.rs");
    let source = layer(BLACKJACK, "io.angzarr.examples.v1");
    let player_table = &source[source.find("pub trait PlayerTablePolicy").unwrap()..];
    assert!(player_table.contains("fn move_decided("), "{player_table}");
    // What it sends the table: its `Outputs`, held to its sends, commands
    // and facts alike (decisions 14.69, 14.126).
    assert!(
        player_table.contains("Result<Outputs<PlayerTablePolicySends>, Bug>"),
        "{player_table}"
    );
}

#[test]
fn test_a_decision_returns_its_commands_emits() {
    const TABLE: &str = "io/angzarr/examples/v1/table.proto";
    let source = layer(BLACKJACK, "io.angzarr.examples.v1");
    let table = &source[source.find("pub trait Table").unwrap()..];
    // Every handling returns its input's emits enum (the owner's ruling "R9
    // generated API"), and the table refuses with the choice of its
    // command's refusal types.
    for expected in [
        "        cmd: &PlaceBet,\n        ctx: &Context,\n    ) -> Result<PlaceBetEmits<Self>, Failed<PlaceBetRefuses>>;",
        "        cmd: &Hit,\n        ctx: &Context,\n    ) -> Result<HitEmits<Self>, Failed<HitRefuses>>;",
        "        cmd: &CreateTable,\n        ctx: &Context,\n    ) -> Result<CreateTableEmits<Self>, Failed<CreateTableRefuses>>;",
        "        cmd: &DealRound,\n        ctx: &Context,\n    ) -> Result<DealRoundEmits<Self>, Failed<DealRoundRefuses>>;",
        "        cmd: &ConfirmSeat,\n        ctx: &Context,\n    ) -> Result<ConfirmSeatEmits<Self>, Failed<SeatNotConfirmable>>;",
        // ReleaseSeat is a fact (ruling 9, decision 14.69): recorded, never
        // refused.
        "fn release_seat(&self, fact: &ReleaseSeat, ctx: &Context) -> Result<ReleaseSeatEmits, Bug>;",
    ] {
        assert!(
            flat(table).contains(&flat(expected)),
            "{expected}:\n{table}"
        );
    }
    let files = scaffold(&descriptors(BLACKJACK), &[TABLE]).unwrap();
    let state = &file_at(&files, "default_table.rs").source;
    assert!(
        state.contains("pub state: crate::wire::TableState,"),
        "{state}"
    );
}

// ------------------------------------------------------------- adapters

#[test]
fn test_adapters_match_the_golden_file() {
    let source = adapters(&descriptors(BUYIN), BUYIN, &[]).unwrap();
    golden("buyin.adapters.rs", &source);
}

/// Each policy's adapter is its kernel `Policy` over its source and target
/// types; its name, aggregates and what it sends (decision 14.126), by full
/// name, are its generated descriptor's (ruling R9).
#[test]
fn test_adapters_name_each_policy_by_its_aggregates() {
    let source = adapters(&descriptors(BUYIN), BUYIN, &[]).unwrap();
    let flat = squash(&source);
    for name in [
        "Policy for BuyInWalletPolicy<I> { type Sources = BuyIn; type Target = Wallet;",
        "Policy for WalletBuyInPolicy<I> { type Sources = Wallet; type Target = BuyIn;",
    ] {
        let name = squash(name);
        assert!(flat.contains(&name), "{name}:\n{source}");
    }
    let policy = |name: &str| match described(BUYIN, name).kind {
        Some(angzarr_proto::v1::component_descriptor::Kind::Policy(policy)) => policy,
        other => panic!("{name} is no policy: {other:?}"),
    };
    let buyin_wallet = policy("policy-buyin-wallet");
    assert_eq!(buyin_wallet.input_aggregates, ["buyin"]);
    assert_eq!(buyin_wallet.output_aggregate, "wallet");
    assert_eq!(
        buyin_wallet.sends,
        [
            "buyin.v1.Hold",
            "buyin.v1.RecordBuyInRefused",
            "buyin.v1.HoldLost"
        ]
    );
    let wallet_buyin = policy("policy-wallet-buyin");
    assert_eq!(wallet_buyin.input_aggregates, ["wallet"]);
    assert_eq!(wallet_buyin.output_aggregate, "buyin");
}

/// An AGGREGATE_HANDLES command's handler is handed the window and answers
/// only through its `resolve` (decision 14.122, C-1048), in the interface
/// and in the adapter that delegates to it and routes it its window; a
/// STRICT command's beside it takes no window.
#[test]
fn test_only_an_aggregate_handles_handler_takes_the_window() {
    const WINDOW: &[&str] = &["window/v1/window.proto"];
    let flat = |source: String| source.split_whitespace().collect::<String>();
    let domain = flat(layer(WINDOW, "window.v1"));
    for wanted in [
        "pubuse::angzarr_embedded::markup::{Resolved,Window};",
        "fnadd_item(&self,cmd:&AddItem,window:Window<OrderEvent>,ctx:&Context,)->Result<Resolved<AddItemEmits<Self>>,Failed<OrderClosed>>;",
        "fnadd_note(&self,cmd:&AddNote,ctx:&Context,)->Result<AddNoteEmits<Self>,Failed<Unrefusable>>;",
    ] {
        assert!(domain.contains(wanted), "{wanted}:\n{domain}");
    }
    let adapters = squash(&adapters(&descriptors(WINDOW), WINDOW, &[]).unwrap());
    for wanted in [
        "Resolved,WindowOf",
        "::angzarr_embedded::markup::windowed::<Self,AddItem,_,_>(cctx,Self::add_item)?",
        "window:WindowOf<Self>,ctx:&Context)->Result<Resolved<Emit<Self>>,Failed<OrderClosed>>",
        "crate::domain::Order::add_item(&self.0,&cmd,window,ctx).map(|resolved|resolved.map(Self::add_item_emits))}",
        "fnadd_note(&self,cmd:AddNote,ctx:&Context)->Result<Emit<Self>,Failed<Unrefusable>>",
    ] {
        assert!(adapters.contains(wanted), "{wanted}:\n{adapters}");
    }
    let Some(angzarr_proto::v1::component_descriptor::Kind::Aggregate(order)) =
        described(WINDOW, "order").kind
    else {
        panic!("the order is an aggregate");
    };
    let add_item = (order.commands.iter())
        .find(|c| c.type_name == "window.v1.AddItem")
        .expect("AddItem");
    assert_eq!(
        add_item.conflict(),
        angzarr_proto::v1::ConflictMode::AggregateHandles
    );
    assert_eq!(add_item.refuses, ["window.v1.OrderClosed"]);
}

/// A policy of several sources (decision 14.118) reads the events of each:
/// its adapter names every source aggregate its events come from, in the
/// order first named.
#[test]
fn test_a_policys_adapter_names_each_of_its_sources() {
    const MULTI: &[&str] = &["multi/v1/multi.proto"];
    let source = adapters(&descriptors(MULTI), MULTI, &[]).unwrap();
    let flat = squash(&source);
    let declaration = "typeSources=(Order,Returns);typeTarget=Inventory;";
    assert!(flat.contains(declaration), "{source}");
}

/// A policy sending a command that can refuse has ONE refusal callback,
/// delegating to its interface's required `refused`: it reads the command
/// refused and the refusal as its own choices of what it sends from the
/// refused answer and hands them on, and the kernel gets its `Outputs` as
/// the router's outputs: the generated policy never declines (decisions
/// 14.89, 14.126, 14.140).
#[test]
fn test_adapters_wire_the_one_translating_refusal_callback() {
    let source = adapters(&descriptors(BUYIN), BUYIN, &[]).unwrap();
    let file = parse_adapters(&source);
    let imp = inherent_impl(&file, "BuyInWalletPolicy");
    assert_eq!(method_names(imp), ["buy_in_started", "refused"]);
    assert!(
        squash(&source).contains(&squash(
            "::angzarr_embedded::markup::refusal_answer(Self::refused(self, refused))"
        )),
        "{source}"
    );
    let callback = methods(imp)[1];
    assert_eq!(
        callback
            .sig
            .inputs
            .iter()
            .skip(1)
            .map(|input| match input {
                syn::FnArg::Typed(t) => text(&t.ty),
                syn::FnArg::Receiver(_) => String::new(),
            })
            .collect::<Vec<_>>(),
        ["&Refused"]
    );
    assert_eq!(
        text(&callback.sig.output),
        "->::core::result::Result<Outputs<BuyInWalletPolicyRefusalSends>,Bug>"
    );
    assert_eq!(
        text(&callback.block),
        "{let(command,refusal)=BuyInWalletPolicyRefusal::read(refused)?;\
         crate::domain::BuyInWalletPolicy::refused(&self.0,command,refusal,refused)}"
    );
    // The wallet's policy to the buy-in: its own one callback.
    let other = inherent_impl(&file, "WalletBuyInPolicy");
    assert_eq!(method_names(other), ["held", "refused"]);
    assert!(
        text(&methods(other)[1].block).contains("WalletBuyInPolicyRefusal::read(refused)"),
        "{}",
        text(&methods(other)[1].block)
    );
}

const KINDS: &[&str] = &["kinds/v1/kinds.proto"];

/// The one command the ledger's policy sends the audit aggregate, RunAudit,
/// refuses two types (PostRefused and Unreasoned): the policy's refusal is
/// the choice of exactly those, in declaration order.
#[test]
fn test_a_refused_method_takes_the_choice_of_the_sent_commands_refusals() {
    let source = layer(KINDS, "kinds.v1");
    assert!(
        flat(&source).contains(&flat(
            "fn refused(&self, command: LedgerAuditPolicyCommand, refusal: LedgerAuditPolicyRefusal, ctx: &Refused) -> Result<Outputs<LedgerAuditPolicyRefusalSends>, Bug>;"
        )),
        "{source}"
    );
    let file = syn::parse_file(&source).unwrap();
    let arms: Vec<String> = file
        .items
        .iter()
        .find_map(|i| match i {
            syn::Item::Enum(e) if e.ident == "LedgerAuditPolicyRefusal" => {
                Some(e.variants.iter().map(|v| v.ident.to_string()).collect())
            }
            _ => None,
        })
        .expect("the policy's refusal choice");
    assert_eq!(arms, ["PostRefused", "Unreasoned"]);
    let files = scaffold(&descriptors(KINDS), KINDS).unwrap();
    let source = &file_at(&files, "default_ledger_audit_policy.rs").source;
    assert!(
        source.contains("_refusal: LedgerAuditPolicyRefusal,"),
        "{source}"
    );
}

/// A fact handler's adapter hands the interface its context too: the
/// router's `FactEmit`, its one failure a Bug, never a refusal.
#[test]
fn test_adapters_forward_a_fact_handlers_context() {
    let source = adapters(&descriptors(BUYIN), BUYIN, &[]).unwrap();
    let file = parse_adapters(&source);
    let buy_in = inherent_impl(&file, "BuyIn");
    let fact = methods(buy_in)
        .into_iter()
        .find(|m| m.sig.ident == "hold_lost")
        .expect("the HoldLost handler");
    assert_eq!(
        text(&fact.block),
        "{crate::domain::BuyIn::hold_lost(&self.0,&fact,ctx).map(|emits|FactEmit::of(Self::hold_lost_emits(emits))).map_err(::angzarr_embedded::markup::Bug::from)}"
    );
    assert_eq!(
        text(&fact.sig.output),
        "->Result<FactEmit<Self>,::angzarr_embedded::markup::Bug>"
    );
}

/// The route and the signature follow the message's option (C-0648): a
/// command is the kernel's command (`Decides`, routed `on_command`),
/// returning the markup's `Emit` and failing with its refusal type (in a
/// `Failed` so it can still be a bug) or, refusing nothing, with
/// `Failed<Unrefusable>`; a fact is the kernel's fact (`Ingests`, routed
/// `on_fact`), returning the router's `FactEmit` and failing only with its
/// `Bug`, never refused.
#[test]
fn test_each_handler_is_marked_and_typed_by_its_messages_option() {
    let source = adapters(&descriptors(BUYIN), BUYIN, &[]).unwrap();
    let file = parse_adapters(&source);
    let buy_in = inherent_impl(&file, "BuyIn");
    let flat = squash(&source);
    for routed in [
        ".on_command(\"buyin.v1.StartBuyIn\",|any,state,cctx|{::angzarr_embedded::markup::run_command::<Self,StartBuyIn,_,_>(any,state,cctx,Self::start_buy_in)})",
        ".on_command(\"buyin.v1.RecordHeld\",",
        ".on_fact(\"buyin.v1.HoldLost\",|any,state,cctx|{::angzarr_embedded::markup::run_fact::<Self,HoldLost>(any,state,cctx,Self::hold_lost)})",
        "impl<I:crate::domain::BuyIn>::angzarr_embedded::markup::Decides<StartBuyIn>forBuyIn<I>{}",
        "impl<I:crate::domain::BuyIn>::angzarr_embedded::markup::Ingests<HoldLost>forBuyIn<I>{}",
    ] {
        assert!(flat.contains(routed), "{routed}:\n{source}");
    }
    assert_eq!(
        signatures(buy_in)[..3],
        [
            "fnstart_buy_in(&self,cmd:StartBuyIn,ctx:&Context,)->Result<Emit<Self>,Failed<BuyInRefused>>",
            "fnrecord_held(&self,cmd:RecordHeld,ctx:&Context,)->Result<Emit<Self>,Failed<BuyInRefused>>",
            "fnhold_lost(&self,fact:HoldLost,ctx:&Context,)->Result<FactEmit<Self>,::angzarr_embedded::markup::Bug>",
        ]
    );
    // A command that refuses nothing cannot refuse: it fails with
    // `Failed<Unrefusable>` and lists no `refuses`.
    let kinds = adapters(&descriptors(KINDS), KINDS, &[]).unwrap();
    let kinds = parse_adapters(&kinds);
    let ledger = inherent_impl(&kinds, "Ledger");
    let open = methods(ledger)
        .into_iter()
        .find(|m| m.sig.ident == "open")
        .expect("the Open handler");
    assert_eq!(
        text(&open.sig.output),
        "->Result<Emit<Self>,Failed<Unrefusable>>"
    );
    assert!(open.attrs.is_empty(), "{}", text(open));
}

/// Scheme A: each adapter is named its component's stem and is generic
/// over the implementation it wraps, its first (`Default<Component>`, the
/// scaffold's) by default, so another implementation of the interface is
/// registered without editing generated code; every kernel impl is over
/// any implementation, and the generated registration names the adapter
/// over the implementation it is handed.
#[test]
fn test_each_adapter_is_generic_over_its_implementation_its_first_by_default() {
    let source = squash(&adapters(&descriptors(BUYIN), BUYIN, &[]).unwrap());
    for (name, module) in [
        ("Wallet", "default_wallet"),
        ("BuyIn", "default_buy_in"),
        ("BuyInWalletPolicy", "default_buy_in_wallet_policy"),
        ("WalletBuyInPolicy", "default_wallet_buy_in_policy"),
    ] {
        let declared = squash(&format!(
            "pub struct {name}<I: crate::domain::{name} = crate::{module}::Default{name}>(pub I);"
        ));
        assert!(source.contains(&declared), "{declared}:\n{source}");
    }
    for kernel in [
        "impl<I: crate::domain::Wallet> ::angzarr_embedded::Aggregate for Wallet<I>",
        "impl<I: crate::domain::BuyIn> ::angzarr_embedded::markup::Routed for BuyIn<I>",
        "impl<I: crate::domain::BuyInWalletPolicy> ::angzarr_embedded::markup::Policy for BuyInWalletPolicy<I>",
    ] {
        assert!(source.contains(&squash(kernel)), "{kernel}:\n{source}");
    }
    let register =
        squash(&angzarr_codegen::register(&descriptors(BUYIN), BUYIN, &[], "1.0.0").unwrap());
    assert!(
        register.contains(&squash(
            "registry.aggregate::<crate::adapters::Wallet<I>>(::angzarr_embedded::GeneratedDescriptors::descriptor(REGISTER_DESCRIPTORS, \"wallet\")?, move || crate::adapters::Wallet(implementation()))?;"
        )),
        "{register}"
    );
}

/// A command handler's adapter hands the interface its context; a policy
/// reaction's hands it its context and answers its Result.
#[test]
fn test_adapters_forward_each_handlers_context() {
    let source = adapters(&descriptors(BUYIN), BUYIN, &[]).unwrap();
    let file = parse_adapters(&source);
    let wallet = inherent_impl(&file, "Wallet");
    assert_eq!(
        text(&methods(wallet)[0].block),
        "{crate::domain::Wallet::deposit(&self.0,&cmd,ctx).map(Self::deposit_emits)}"
    );
    let policy = inherent_impl(&file, "BuyInWalletPolicy");
    let reaction = methods(policy)[0];
    assert_eq!(
        text(&reaction.sig.output),
        "->::core::result::Result<Commands<Wallet>,Report>"
    );
    // Its outputs become the kernel's commands; a bug, or a root its
    // outputs could not derive, its report.
    assert_eq!(
        text(&reaction.block),
        "{crate::domain::BuyInWalletPolicy::buy_in_started(&self.0,event,ctx).map_err(|bug|Report::of(&bug))?.into_commands().map_err(|underived|Report::of(&underived))}"
    );
}

/// A policy reaction is a pure function of the event and its context (the
/// owner's ruling "R9 generated API"), answering its `Outputs`, held to
/// what it sends (decision 14.126), or its error, a bug.
#[test]
fn test_an_interface_gives_a_policy_reaction_its_context_and_a_result() {
    let source = buyin_layer();
    assert!(
        source.contains(
            "    fn buy_in_started(\n        &self,\n        event: &BuyInStarted,\n        ctx: &PolicyContext,\n    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug>;"
        ),
        "{source}"
    );
}

/// An aggregate's handlers fail with the generated layer's `Failed`, larger
/// than clippy's `result_large_err` allows; the generated module allows it,
/// so no application's include site need (item S).
#[test]
fn test_adapters_allow_an_aggregates_large_failure() {
    let source = adapters(&descriptors(BUYIN), BUYIN, &[]).unwrap();
    let file = syn::parse_file(&source).unwrap();
    let module = file
        .items
        .iter()
        .find_map(|i| match i {
            syn::Item::Mod(m) if m.ident == "adapters" => Some(m),
            _ => None,
        })
        .expect("the adapters module");
    assert!(
        module
            .attrs
            .iter()
            .any(|a| text(a) == "#[allow(clippy::result_large_err)]"),
        "{source}"
    );
}

/// A policy a child process serves has no adapter here, named by its name
/// in the application; the aggregates it joins keep theirs.
#[test]
fn test_adapters_leave_a_child_policy_to_its_process() {
    let all = adapters(&descriptors(BUYIN), BUYIN, &[]).unwrap();
    assert!(all.contains("for BuyInWalletPolicy"), "{all}");
    let source = adapters(&descriptors(BUYIN), BUYIN, &["policy-buyin-wallet"]).unwrap();
    assert!(!source.contains("BuyInWalletPolicy"), "{source}");
    assert!(source.contains("for WalletBuyInPolicy"), "{source}");
}

/// An aggregate served by a child process is no aggregate here: a policy
/// names it by its command set (`CommandTarget`, with `Decides` of each
/// command) and its event set (`EventSource`, with `Ingests` of each
/// fact), and no stand-in markup is generated for it.
#[test]
fn test_adapters_name_a_remote_aggregate_by_its_commands_and_events() {
    let source = adapters(&descriptors(BUYIN), BUYIN, &["buyin"]).unwrap();
    let file = parse_adapters(&source);
    let impls: Vec<&syn::ItemImpl> = file
        .items
        .iter()
        .filter_map(|i| match i {
            syn::Item::Impl(imp) if text(&imp.self_ty) == "BuyIn" => Some(imp),
            _ => None,
        })
        .collect();
    assert!(
        impls.iter().all(|imp| imp.trait_.is_some()),
        "no markup impl of the buy-in: {source}"
    );
    let traits: Vec<String> = impls
        .iter()
        .filter_map(|imp| imp.trait_.as_ref().map(|t| text(&t.0)))
        .collect();
    assert_eq!(
        traits,
        [
            "CommandTarget",
            "Decides<StartBuyIn>",
            "Decides<RecordHeld>",
            "EventSource",
            "Ingests<HoldLost>",
        ]
    );
    let body = |name: &str| {
        impls
            .iter()
            .find(|imp| imp.trait_.as_ref().is_some_and(|t| text(&t.0) == name))
            .map(|imp| imp.items.iter().map(text).collect::<String>())
            .unwrap()
    };
    let target = body("CommandTarget");
    assert!(
        target.contains("constAGGREGATE:&'staticstr=\"buyin\";"),
        "{target}"
    );
    assert!(
        target.contains(
            "vec![\"buyin.v1.StartBuyIn\".to_string(),\"buyin.v1.RecordHeld\".to_string()]"
        ),
        "{target}"
    );
    let events = body("EventSource");
    assert!(
        events.contains("constAGGREGATE:&'staticstr=\"buyin\";"),
        "{events}"
    );
    assert!(
        events.contains(
            "vec![\"buyin.v1.BuyInStarted\".to_string(),\"buyin.v1.BuyInHeld\".to_string(),\"buyin.v1.BuyInFailed\".to_string()]"
        ),
        "{events}"
    );
    assert!(!source.contains("crate::default_buy_in::"), "{source}");
    assert!(!source.contains("unreachable!"), "{source}");
}

/// The markup the adapters import, by name.
fn markup_imports(source: &str) -> Vec<String> {
    let file = parse_adapters(source);
    let tree = file
        .items
        .iter()
        .find_map(|i| match i {
            syn::Item::Use(u) if text(u).contains("markup::") => Some(text(&u.tree)),
            _ => None,
        })
        .expect("a markup import");
    let (_, names) = tree.rsplit_once('{').unwrap();
    names
        .trim_end_matches('}')
        .split(',')
        .map(str::to_string)
        .collect()
}

/// A remote aggregate's import takes `Decides` only when a command of its own
/// reaches it, `Ingests` only when a fact does: the kinds audit, commands
/// alone, imports `Decides` and no `Ingests`; the buy-in, a fact as well,
/// both.
#[test]
fn test_adapters_import_a_remote_aggregates_markup_by_its_inputs() {
    let audit = adapters(&descriptors(KINDS), KINDS, &["audit"]).unwrap();
    let imports = markup_imports(&audit);
    assert!(imports.iter().any(|m| m == "Decides"), "{imports:?}");
    assert!(!imports.iter().any(|m| m == "Ingests"), "{imports:?}");
    let buyin = adapters(&descriptors(BUYIN), BUYIN, &["buyin"]).unwrap();
    let imports = markup_imports(&buyin);
    assert!(imports.iter().any(|m| m == "Decides"), "{imports:?}");
    assert!(imports.iter().any(|m| m == "Ingests"), "{imports:?}");
}

// ------------------------------------------------------------- --missing

/// The wallet's implementation as a user has it: Hold and Held absent (the
/// proto gained them later), a method and a doc comment of the user's own,
/// and the decision of a command the proto no longer declares.
const USER_WALLET_IMPL: &str = r#"//! The wallet, mine.

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultWallet {
    pub state: crate::wire::WalletState,
}

impl Wallet for DefaultWallet {
    /// The user's own doc, which `--missing` must keep byte for byte.
    fn deposit(&self, cmd: &Deposit, _ctx: &Context) -> Result<Vec<WalletEvent>, Failed<DepositRefused>> {
        Ok(vec![Deposited { cents: cmd.cents }.into()]) // USER-WRITTEN
    }

    fn record_buy_in_refused(&self, _fact: &RecordBuyInRefused, _ctx: &Context) -> Result<Vec<WalletEvent>, Bug> {
        Ok(Vec::new())
    }

    fn apply_buy_in_refusal_recorded(&mut self, _event: &BuyInRefusalRecorded) {}

    fn withdraw(&self, cmd: &Withdraw, _ctx: &Context) -> Result<Deposited, Failed<Unrefusable>> {
        todo!()
    }

    fn apply_deposited(&mut self, event: &Deposited) {
        self.state.balance += event.cents;
    }
}
"#;

#[test]
fn test_complete_adds_only_the_absent_required_methods_to_the_implementation() {
    let files = buyin();
    let completion = complete(
        file_at(&files, "default_wallet.rs"),
        USER_WALLET_IMPL,
        Existing::Complete,
    )
    .unwrap();
    let expected = USER_WALLET_IMPL.replace(
        "        self.state.balance += event.cents;\n    }\n}",
        "        self.state.balance += event.cents;\n    }\n\n    \
         fn hold(\n        &self,\n        _cmd: &Hold,\n        _ctx: &Context,\n    ) -> Result<HoldEmits<Self>, Failed<InsufficientFunds>> {\n        todo!()\n    }\n\n    \
         fn apply_held(_state: &mut Self, _event: &Held) {\n        todo!()\n    }\n}",
    );
    assert_eq!(completion.completed, Some(expected));
    assert_eq!(
        completion.notes,
        Notes {
            obsolete: vec!["withdraw".to_string()],
            optional: snapshots(),
            ..Notes::default()
        }
    );
}

/// Kept, a file is never written: what it lacks is reported, and what it
/// has for a message the protos no longer declare.
#[test]
fn test_complete_of_a_kept_file_reports_what_it_lacks_and_what_is_obsolete() {
    let files = buyin();
    let completion = complete(
        file_at(&files, "default_wallet.rs"),
        USER_WALLET_IMPL,
        Existing::Keep,
    )
    .unwrap();
    assert_eq!(completion.completed, None);
    assert_eq!(
        completion.notes,
        Notes {
            lacks: vec!["hold".to_string(), "apply_held".to_string()],
            obsolete: vec!["withdraw".to_string()],
            optional: snapshots(),
            ..Notes::default()
        }
    );
}

/// A policy's refusal callback is required (decisions 14.89, 14.99): `--missing`
/// adds one an existing implementation lacks, as any required method, and
/// a kept file reports it.
#[test]
fn test_complete_adds_a_missing_refused_method() {
    let plain = buyin();
    let path = "default_buy_in_wallet_policy.rs";
    let fresh = file_at(&plain, path);
    let start = fresh.source.find("    fn refused(").unwrap();
    let end = start + fresh.source[start..].find("    }\n").unwrap() + "    }\n".len();
    let mine = format!("{}{}", &fresh.source[..start], &fresh.source[end..]);
    let kept = complete(fresh, &mine, Existing::Keep).unwrap();
    assert_eq!(kept.completed, None);
    assert_eq!(kept.notes.lacks, ["refused"]);
    assert!(kept.notes.optional.is_empty());
    let completed = complete(fresh, &mine, Existing::Complete)
        .unwrap()
        .completed
        .expect("the required callback is added");
    assert!(completed.contains("fn refused("), "{completed}");
}

#[test]
fn test_complete_refuses_a_command_taken_as_a_fact() {
    let files = buyin();
    let fresh = file_at(&files, "default_buy_in.rs");
    let as_fact = fresh
        .source
        .replace("_cmd: &RecordHeld", "_fact: &RecordHeld");
    assert_ne!(as_fact, fresh.source);
    assert_eq!(
        complete(fresh, &as_fact, Existing::Keep),
        Err(CodegenError::Use(UseError::InputMismatch {
            path: "default_buy_in.rs".to_string(),
            message: "buyin.v1.RecordHeld".to_string(),
            expected: "cmd".to_string(),
            found: "fact".to_string(),
        }))
    );
}

#[test]
fn default_test_complete_refuses_a_file_without_the_components() {
    let files = buyin();
    assert_eq!(
        complete(
            file_at(&files, "default_wallet.rs"),
            "//! Not the wallet any more.\n",
            Existing::Keep
        ),
        Err(CodegenError::Use(UseError::ScaffoldImplNotFound {
            path: "default_wallet.rs".to_string(),
            component: "buyin.v1.WalletState".to_string(),
        }))
    );
}

#[test]
fn test_complete_inserts_before_a_closing_brace_that_ends_a_line() {
    let files = buyin();
    let user = USER_WALLET_IMPL.replace(
        "        self.state.balance += event.cents;\n    }\n}\n",
        "        self.state.balance += event.cents;\n    } }\n",
    );
    assert_ne!(user, USER_WALLET_IMPL);
    let completed = complete(
        file_at(&files, "default_wallet.rs"),
        &user,
        Existing::Complete,
    )
    .unwrap()
    .completed
    .expect("hold and apply_held are absent");
    assert!(
        completed.ends_with(
            "    } \n\n    fn hold(\n        &self,\n        _cmd: &Hold,\n        _ctx: &Context,\n    ) -> Result<HoldEmits<Self>, Failed<InsufficientFunds>> {\n        todo!()\n    }\n\n    \
             fn apply_held(_state: &mut Self, _event: &Held) {\n        todo!()\n    }\n}\n"
        ),
        "{completed}"
    );
}

#[test]
fn test_complete_takes_a_method_naming_its_event_otherwise_as_present() {
    let files = buyin();
    let fresh = file_at(&files, "default_wallet.rs");
    let renamed = fresh
        .source
        .replace("_event: &Deposited", "deposited: &Deposited");
    assert_ne!(renamed, fresh.source);
    assert_eq!(
        complete(fresh, &renamed, Existing::Complete)
            .unwrap()
            .completed,
        None
    );
}

/// A manifest is never completed: its pins that are not this CLI's are
/// reported (item S Q8).
#[test]
fn test_complete_of_a_manifest_reports_its_pins_that_drift() {
    let fresh = ScaffoldFile {
        component: String::new(),
        path: "Cargo.toml".to_string(),
        source: "[dependencies]\nangzarr-embedded = { git = \"g\", rev = \"new\" }\nother = { git = \"o\", rev = \"x\" }\n".to_string(),
        owner: Owner::User,
        optional: Vec::new(),
        selected: Vec::new(),
    };
    let mine = "[dependencies]\nangzarr-embedded = { git = \"g\", rev = \"old\" }\nother = { path = \"../o\" }\n";
    let completion = complete(&fresh, mine, Existing::Complete).unwrap();
    assert_eq!(completion.completed, None);
    assert_eq!(
        completion.notes.drift,
        [angzarr_codegen::PinDrift {
            dependency: "angzarr-embedded".to_string(),
            pinned: "old".to_string(),
            cli: "new".to_string(),
        }]
    );
    assert_eq!(
        complete(&fresh, &fresh.source, Existing::Keep)
            .unwrap()
            .notes,
        Notes::default()
    );
}

/// The generated descriptor carries an aggregate's conflict declarations
/// (decision 14.122), so the descriptor the application registers judges a
/// stale command as the coordinator does: a command's conflict mode, and
/// each event's commuting events.
#[test]
fn test_the_adapters_carry_conflict_modes_and_commuting_pairs() {
    use angzarr_proto::v1::ConflictMode;
    const FILES: &[&str] = &["commuting/v1/tally.proto"];
    let name = angzarr_codegen::descriptors(&descriptors(FILES), FILES, "1.0.0").unwrap()[0]
        .name
        .clone();
    let Some(angzarr_proto::v1::component_descriptor::Kind::Aggregate(tally)) =
        described(FILES, &name).kind
    else {
        panic!("the tally is an aggregate");
    };
    let conflict = |command: &str| {
        let found = tally.commands.iter().find(|c| c.type_name == command);
        found.map(|c| c.conflict()).expect(command)
    };
    assert_eq!(conflict("commuting.v1.Add"), ConflictMode::Commutative);
    assert_eq!(conflict("commuting.v1.Note"), ConflictMode::Unspecified);
    let commutes = |event: &str| {
        let found = tally.events.iter().find(|e| e.type_name == event);
        found.map(|e| e.commutes_with.clone()).expect(event)
    };
    assert_eq!(commutes("commuting.v1.Added"), ["commuting.v1.Noted"]);
    assert_eq!(commutes("commuting.v1.Noted"), ["commuting.v1.Added"]);
}
