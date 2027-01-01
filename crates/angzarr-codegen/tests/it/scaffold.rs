//! The scaffold, split so the user never edits a generated file and a run
//! never rewrites the user's: per component its interface (a trait over the
//! domain types) in the generated domain layer, and its implementation, the
//! user's, written once (`angzarr scaffold components`) and never overwritten,
//! `--missing` adding the required methods it lacks; and the adapters, the
//! CLI's, regenerated every build, carrying angzarr-embedded's markup and
//! delegating to the interface. Pinned by golden files
//! (`tests/golden/rust/buyin`, `tests/golden/buyin.adapters.rs`); that the
//! adapters compile against angzarr-embedded is angzarr-build's
//! `tests/it/local.rs`.

use crate::common;

use angzarr_codegen::{
    CodegenError, Completion, Existing, MarkupError, Notes, Owner, ProtoError, ScaffoldFile,
    UseError, adapters, complete, markup_domain, scaffold, scaffold_with,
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
        crate::common::write(&path, actual).unwrap();
        return;
    }
    let expected = crate::common::read_to_string(&path).unwrap_or_else(|_| panic!("no {path}"));
    assert_eq!(actual, expected, "{path}");
}

#[test]
fn test_scaffold_writes_an_implementation_per_component() {
    let files = buyin();
    assert!(files.iter().all(|f| f.owner == Owner::User));
    let mut placed: Vec<(String, String)> =
        (files.into_iter()).map(|f| (f.component, f.path)).collect();
    placed.sort();
    let at = |c: &str, p: &str| (c.to_string(), p.to_string());
    assert_eq!(
        placed,
        [
            at("buyin.v1.BuyIn", "default_buy_in.rs"),
            at(
                "buyin.v1.BuyInWalletPolicy",
                "default_buy_in_wallet_policy.rs"
            ),
            at("buyin.v1.Table", "default_table.rs"),
            at(
                "buyin.v1.TableBuyInPolicy",
                "default_table_buy_in_policy.rs"
            ),
            at("buyin.v1.Wallet", "default_wallet.rs"),
            at(
                "buyin.v1.WalletBuyInPolicy",
                "default_wallet_buy_in_policy.rs"
            ),
            at(
                "buyin.v1.WalletTablePolicy",
                "default_wallet_table_policy.rs"
            ),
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
    for name in [
        "BuyIn",
        "Wallet",
        "Table",
        "TableBuyInPolicy",
        "WalletBuyInPolicy",
        "BuyInWalletPolicy",
        "WalletTablePolicy",
    ] {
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
        7,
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

/// Why (ruling 628): a function that nobody wrote says so when it is built, and
/// fails when it is run; it never panics, which would be tried again and again, and
/// ends the program in a release. A fold cannot fail: it stays `todo!()`.
#[test]
fn test_every_implementation_body_is_marked_unwritten_and_every_parameter_unused() {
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
        // The snapshots are written over the state the scaffold holds.
        let written = |f: &&syn::ImplItemFn| {
            let name = f.sig.ident.to_string();
            !["snapshot", "restore", "stream_deleted", "stream_ended"].contains(&&*name)
        };
        for f in methods(imp).into_iter().filter(written) {
            let body = text(&f.block);
            match f.sig.ident.to_string().starts_with("apply_") {
                true => assert_eq!(body, "{todo!()}"),
                false => assert!(body.starts_with("{unwritten!(\"Write"), "{body}"),
            }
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
            "fn refund_captured(&self, fact: &RefundCaptured, ctx: &Context) -> Result<RefundCapturedEmits, Bug>;"
        )),
        "a fact fails only with a Bug:\n{source}"
    );
    assert!(
        flat(&source).contains(&flat(
            "fn seat_player(&self, cmd: &SeatPlayer, ctx: &Context) -> Result<SeatPlayerEmits<Self>, Failed<TableFull>>;"
        )),
        "{source}"
    );
}

/// A policy sending a command that can refuse has ONE required `refused`
/// callback: the command refused (the choice of the sent commands that can
/// refuse), the refusal (the choice of their refusal messages) and the
/// refused answer, answering its compensation or a Bug, never declining
/// (decisions 14.89, 14.126, 14.140; C-1042, C-1078).
#[test]
fn test_a_policys_interface_requires_its_one_refusal_callback() {
    let source = buyin_layer();
    let wallet_table = policy_trait(&source, "WalletTablePolicy");
    assert!(
        flat(wallet_table).contains(&flat(
            "fn refused(&self, command: WalletTablePolicyCommand, refusal: WalletTablePolicyRefusal, ctx: &Refused) -> Result<Option<RefundCaptured>, Bug>;"
        )),
        "{wallet_table}"
    );
    assert!(!source.contains("Ok(None)"), "{source}");
    // One callback, not one per command.
    for component in ["WalletTablePolicy", "BuyInWalletPolicy"] {
        let interface = policy_trait(&source, component);
        assert_eq!(interface.matches("fn refused(").count(), 1, "{interface}");
        assert!(!interface.contains("_refused("), "{interface}");
    }
    // A policy sending only facts has none.
    let table_buy_in = policy_trait(&source, "TableBuyInPolicy");
    assert!(!table_buy_in.contains("fn refused("), "{table_buy_in}");
}

/// What a policy is handed back is a choice with one arm per refusal message
/// the commands it SENDS name, each once (typed only, decision 14.95;
/// narrowed to the sends, 14.126); a callback matching it is exhaustive, so a
/// missing arm does not compile. The command refused is the choice of exactly
/// those commands. The target's other commands add nothing.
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
    // It sends SeatPlayer (refusing TableFull), never JoinTable (refusing
    // it too), and a fact, never refused.
    assert_eq!(arms("WalletTablePolicyCommand"), ["SeatPlayer"]);
    assert_eq!(arms("WalletTablePolicyRefusal"), ["TableFull"]);
    // BuyInWallet sends Hold, refusing InsufficientFunds, never Deposit.
    assert_eq!(arms("BuyInWalletPolicyCommand"), ["Hold"]);
    assert_eq!(arms("BuyInWalletPolicyRefusal"), ["InsufficientFunds"]);
    // No choice of a target's refusals, nor of a policy sending only facts.
    for absent in [
        "WalletStateRefusal",
        "TableStateRefusal",
        "TableBuyInPolicyRefusal",
    ] {
        assert!(
            !source.contains(&format!("enum {absent}")),
            "{absent}:\n{source}"
        );
    }
    // A choice built of its types and read from the refused answer.
    assert!(
        flat(&source).contains(&flat(
            "pub fn read(refused: &Refused) -> Result<(WalletTablePolicyCommand, WalletTablePolicyRefusal), Bug>"
        )),
        "{source}"
    );
    assert!(!source.contains("refusal-without-object"), "{source}");
}

/// The implementation is created with its one refusal callback, marked
/// unwritten: it is required, never optional (decisions 14.89, 14.99).
#[test]
fn test_scaffold_writes_the_one_refused_method_of_the_policy() {
    let files = buyin();
    let implementation = file_at(&files, "default_wallet_table_policy.rs");
    let source = &implementation.source;
    assert!(
        flat(source).contains(&flat(
            "fn refused(&self, _command: WalletTablePolicyCommand, _refusal: WalletTablePolicyRefusal, _ctx: &Refused) -> Result<Option<RefundCaptured>, Bug> { unwritten!(\"Write what the refusal leads to, then delete this line.\"); Ok(None) }"
        )),
        "{source}"
    );
    assert_eq!(source.matches("fn refused(").count(), 1, "{source}");
}

/// Why (C-0861): a command that declares no refusal comes back to nobody. A
/// callback for it would be code that every author has to write and nothing
/// ever calls.
#[test]
fn test_a_policy_whose_commands_cannot_be_refused_has_no_refusal_callback() {
    const UNREFUSED: &[&str] = &["unrefused/v1/unrefused.proto"];
    let source = layer(UNREFUSED, "unrefused.v1");
    let interface = policy_trait(&source, "OrderToInventoryPolicy");
    assert!(!interface.contains("fn refused("), "{interface}");
    for absent in [
        "OrderToInventoryPolicyCommand",
        "OrderToInventoryPolicyRefusal",
    ] {
        assert!(!source.contains(absent), "{absent}:\n{source}");
    }
    let adapters = adapters(&descriptors(UNREFUSED), UNREFUSED, &[]).unwrap();
    assert!(!adapters.contains("fn on_refused("), "{adapters}");
    let files = scaffold(&descriptors(UNREFUSED), UNREFUSED).unwrap();
    let implementation = &file_at(&files, "default_order_to_inventory_policy.rs").source;
    assert!(!implementation.contains("refused"), "{implementation}");
    // BuyInWallet and WalletTable send commands that can be refused, TableBuyIn
    // and WalletBuyIn facts alone.
    let buyin = adapters_of_buyin();
    assert_eq!(buyin.matches("fn on_refused(").count(), 2, "{buyin}");
}

/// Why (C-0861, C-1042): a policy may send a command that can be refused
/// beside one that cannot. Its callback is required for the first; an arm for
/// the second would be code that every author writes and nothing ever calls.
#[test]
fn test_a_refusal_callback_is_for_the_commands_that_can_be_refused_alone() {
    const PARTLY: &[&str] = &["partly_refused/v1/partly_refused.proto"];
    let source = layer(PARTLY, "partly_refused.v1");
    for choice in [
        "pub enum OrderToInventoryPolicyCommand { CountStock(CountStock), }",
        "pub enum OrderToInventoryPolicyRefusal { CountUnderWay(CountUnderWay), }",
    ] {
        assert!(flat(&source).contains(&flat(choice)), "{choice}:\n{source}");
    }
    let interface = policy_trait(&source, "OrderToInventoryPolicy");
    let interface: syn::ItemTrait = syn::parse_str(interface).unwrap();
    let callback = interface.items.iter().find_map(|item| match item {
        syn::TraitItem::Fn(method) if method.sig.ident == "refused" => Some(method),
        _ => None,
    });
    let callback = callback.expect("a refusal callback");
    assert!(callback.default.is_none(), "required, so without a body");
}

/// Why (C-1078): a compensation goes to the stream whose event caused the
/// refused command, so a fact of any other aggregate, sent or not, would be
/// refused there. The callback can answer only the facts of the aggregate it
/// follows that its sends lists: of several, one of a generated choice, whose
/// name no message may then take.
#[test]
fn test_a_compensation_is_one_of_the_followed_aggregates_facts_that_are_sent() {
    const PARTLY: &[&str] = &["partly_refused/v1/partly_refused.proto"];
    let source = layer(PARTLY, "partly_refused.v1");
    let choice = "pub enum OrderToInventoryPolicyCompensation { \
                  RecordCountPostponed(RecordCountPostponed), \
                  RecordCountRefused(RecordCountRefused), }";
    assert!(flat(&source).contains(&flat(choice)), "{source}");
    let interface = policy_trait(&source, "OrderToInventoryPolicy");
    let answer = "ctx: &Refused) -> Result<Option<OrderToInventoryPolicyCompensation>, Bug>;";
    assert!(flat(interface).contains(&flat(answer)), "{interface}");
    let adapters = adapters(&descriptors(PARTLY), PARTLY, &[]).unwrap();
    let packed = "compensation.map(::angzarr_embedded::Payload::into_any)";
    assert!(squash(&adapters).contains(&squash(packed)), "{adapters}");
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
    let table = &source[source.find("pub trait TableAggregate:").unwrap()..];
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
    let state = &file_at(&files, "default_table_aggregate.rs").source;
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

/// Each policy's adapter is its kernel `Policy` over its source's
/// domain type (`<Source>Event`); its name, aggregates and what it sends (decision 14.126), by full
/// name, are its generated descriptor's (ruling R9).
#[test]
fn test_adapters_name_each_policy_by_its_aggregates() {
    let source = adapters(&descriptors(BUYIN), BUYIN, &[]).unwrap();
    let flat = squash(&source);
    for name in [
        "Policy for BuyInWalletPolicy<I> { type Sources = BuyInEvent;",
        "Policy for WalletTablePolicy<I> { type Sources = WalletEvent;",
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
    assert_eq!(
        buyin_wallet.sends,
        [
            "buyin.v1.Hold",
            "buyin.v1.CaptureHeld",
            "buyin.v1.RecordHoldRefused"
        ]
    );
    let wallet_table = policy("policy-wallet-table");
    assert_eq!(wallet_table.input_aggregates, ["wallet"]);
    assert_eq!(
        wallet_table.sends,
        ["buyin.v1.SeatPlayer", "buyin.v1.RefundCaptured"]
    );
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
        "crate::domain::Order::add_item(&self.0,cmd,window,ctx).map(|resolved|resolved.map(Self::add_item_emits))}",
        "fnadd_note(&self,cmd:&AddNote,ctx:&Context)->Result<Emit<Self>,Failed<Unrefusable>>",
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

/// A policy's events come from one aggregate: joining several is an
/// aggregate's work, fed with facts (HANDLER-FOLLOW-001).
#[test]
fn test_a_policy_of_two_sources_is_refused_naming_both() {
    const MULTI: &[&str] = &["multi/v1/multi.proto"];
    assert_eq!(
        adapters(&descriptors(MULTI), MULTI, &[]).unwrap_err(),
        CodegenError::Markup(MarkupError::TwoInputAggregates {
            component: "multi.v1.ToInventory".to_string(),
            kind: "COMPONENT_KIND_POLICY".to_string(),
            first: "order".to_string(),
            second: "returns".to_string(),
        })
    );
}

/// A policy sending a command that can refuse has ONE refusal callback,
/// delegating to its interface's required `refused`: it reads the command
/// refused and the refusal as its own choices of what it sends from the
/// refused answer and hands them on, and the kernel gets its compensation
/// packed: the generated policy never declines (decisions 14.89, 14.126,
/// 14.140).
#[test]
fn test_adapters_wire_the_one_translating_refusal_callback() {
    let source = adapters(&descriptors(BUYIN), BUYIN, &[]).unwrap();
    let file = parse_adapters(&source);
    let imp = inherent_impl(&file, "WalletTablePolicy");
    assert_eq!(
        method_names(imp),
        ["captured", "stream_deleted", "stream_ended", "refused"]
    );
    assert!(
        squash(&source).contains(&squash(
            "Self::refused(self, refused).map_err(::angzarr_embedded::markup::Bug::from)"
        )),
        "{source}"
    );
    let callback = methods(imp)[3];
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
        "->::core::result::Result<::core::option::Option<::angzarr_embedded::Any>,Bug,>"
    );
    assert_eq!(
        text(&callback.block),
        "{let(command,refusal)=WalletTablePolicyRefusal::read(refused)?;\
         letcompensation=crate::domain::WalletTablePolicy::refused(&self.0,command,refusal,refused,)?;\
         ::core::result::Result::Ok(compensation.map(::angzarr_embedded::markup::pack_message),)}"
    );
    // A policy sending only facts has none.
    let other = inherent_impl(&file, "TableBuyInPolicy");
    assert_eq!(
        method_names(other),
        ["seat_requested", "stream_deleted", "stream_ended"]
    );
}

const KINDS: &[&str] = &["kinds/v1/kinds.proto"];
const BOOKING: &[&str] = &["booking/v1/booking.proto"];

/// The one command the ledger's policy sends the audit aggregate, RunAudit,
/// refuses two types (PostRefused and Unreasoned): the policy's refusal is
/// the choice of those, in declaration order.
#[test]
fn test_a_refused_method_takes_the_choice_of_the_sent_commands_refusals() {
    let source = layer(KINDS, "kinds.v1");
    assert!(
        flat(&source).contains(&flat(
            "fn refused(&self, command: LedgerAuditPolicyCommand, refusal: LedgerAuditPolicyRefusal, ctx: &Refused) -> Result<Option<Arrived>, Bug>;"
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
    let wallet = inherent_impl(&file, "Wallet");
    let fact = methods(wallet)
        .into_iter()
        .find(|m| m.sig.ident == "refund_captured")
        .expect("the RefundCaptured handler");
    assert_eq!(
        text(&fact.block),
        "{crate::domain::Wallet::refund_captured(&self.0,fact,ctx).map(|emits|FactEmit::of(Self::refund_captured_emits(emits))).map_err(::angzarr_embedded::markup::Bug::from)}"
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
    let wallet = inherent_impl(&file, "Wallet");
    let flat = squash(&source);
    for routed in [
        ".on_command(\"buyin.v1.Deposit\",|any,state,cctx|{::angzarr_embedded::markup::run_command::<Self,Deposit,_,_>(any,state,cctx,Self::deposit)})",
        ".on_command(\"buyin.v1.Hold\",",
        ".on_fact(\"buyin.v1.RefundCaptured\",|any,state,cctx|{::angzarr_embedded::markup::run_fact::<Self,RefundCaptured>(any,state,cctx,Self::refund_captured)})",
        "impl<I:crate::domain::Wallet>::angzarr_embedded::markup::Decides<Deposit>forWallet<I>{}",
        "impl<I:crate::domain::Wallet>::angzarr_embedded::markup::Ingests<RefundCaptured>forWallet<I>{}",
    ] {
        assert!(flat.contains(routed), "{routed}:\n{source}");
    }
    assert_eq!(
        signatures(wallet)[..3],
        [
            "fndeposit(&self,cmd:&Deposit,ctx:&Context,)->Result<Emit<Self>,Failed<DepositRefused>>",
            "fnhold(&self,cmd:&Hold,ctx:&Context,)->Result<Emit<Self>,Failed<InsufficientFunds>>",
            "fncapture_held(&self,fact:&CaptureHeld,ctx:&Context,)->Result<FactEmit<Self>,::angzarr_embedded::markup::Bug>",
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
        ("Table", "default_table"),
        ("TableBuyInPolicy", "default_table_buy_in_policy"),
        ("BuyInWalletPolicy", "default_buy_in_wallet_policy"),
        ("WalletTablePolicy", "default_wallet_table_policy"),
    ] {
        let declared = squash(&format!(
            "pub struct {name}<I: crate::domain::{name} = crate::{module}::Default{name}>(pub I);"
        ));
        assert!(source.contains(&declared), "{declared}:\n{source}");
    }
    for kernel in [
        "impl<I: crate::domain::Wallet> ::angzarr_embedded::Aggregate for Wallet<I>",
        "impl<I: crate::domain::BuyIn> ::angzarr_embedded::Aggregate for BuyIn<I>",
        "impl<I: crate::domain::BuyInWalletPolicy> ::angzarr_embedded::markup::Policy for BuyInWalletPolicy<I>",
    ] {
        assert!(source.contains(&squash(kernel)), "{kernel}:\n{source}");
    }
    let register =
        squash(&angzarr_codegen::register(&descriptors(BUYIN), BUYIN, &[], "1.0.0").unwrap());
    assert!(
        register.contains(&squash(
            "registry.aggregate(::angzarr_embedded::GeneratedDescriptors::descriptor(REGISTER_DESCRIPTORS, \"wallet\")?, move || self.clone())?;"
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
        "{crate::domain::Wallet::deposit(&self.0,cmd,ctx).map(Self::deposit_emits)}"
    );
    let policy = inherent_impl(&file, "BuyInWalletPolicy");
    let reaction = methods(policy)[1];
    assert_eq!(
        text(&reaction.sig.output),
        "->::core::result::Result<Outputs<BuyInWalletPolicySends>,Bug>"
    );
    // Its outputs and its bug are the interface's own; the kernel trait's
    // answer makes them the router's.
    assert_eq!(
        text(&reaction.block),
        "{crate::domain::BuyInWalletPolicy::buy_in_held(&self.0,event,ctx)}"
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
            "    fn buy_in_held(\n        &self,\n        event: &BuyInHeld,\n        ctx: &PolicyContext,\n    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug>;"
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
            .any(|a| text(a).contains("clippy::result_large_err")),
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
    assert!(source.contains("for WalletTablePolicy"), "{source}");
}

/// An aggregate served by a child process is no aggregate here: a policy
/// names it by its command set (`CommandTarget`, with `Decides` of each
/// command) and its event set (`EventSource`, with `Ingests` of each
/// fact), and no stand-in markup is generated for it.
#[test]
fn test_adapters_name_a_remote_aggregate_by_its_commands_and_events() {
    let source = adapters(&descriptors(BUYIN), BUYIN, &["wallet"]).unwrap();
    let file = parse_adapters(&source);
    let impls: Vec<&syn::ItemImpl> = file
        .items
        .iter()
        .filter_map(|i| match i {
            syn::Item::Impl(imp) if text(&imp.self_ty) == "Wallet" => Some(imp),
            _ => None,
        })
        .collect();
    assert!(
        impls.iter().all(|imp| imp.trait_.is_some()),
        "no markup impl of the wallet: {source}"
    );
    let traits: Vec<String> = impls
        .iter()
        .filter_map(|imp| imp.trait_.as_ref().map(|t| text(&t.0)))
        .collect();
    assert_eq!(
        traits,
        [
            "CommandTarget",
            "Decides<Deposit>",
            "Decides<Hold>",
            "EventSource",
            "Ingests<CaptureHeld>",
            "Ingests<RefundCaptured>",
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
        target.contains("constAGGREGATE:&'staticstr=\"wallet\";"),
        "{target}"
    );
    assert!(
        target.contains("vec![\"buyin.v1.Deposit\".to_string(),\"buyin.v1.Hold\".to_string()]"),
        "{target}"
    );
    let events = body("EventSource");
    assert!(
        events.contains("constAGGREGATE:&'staticstr=\"wallet\";"),
        "{events}"
    );
    assert!(
        events.contains(
            "vec![\"buyin.v1.Deposited\".to_string(),\"buyin.v1.Held\".to_string(),\"buyin.v1.Captured\".to_string(),\"buyin.v1.Refunded\".to_string()]"
        ),
        "{events}"
    );
    assert!(!source.contains("crate::default_wallet::"), "{source}");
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
/// alone, imports `Decides` and no `Ingests`; the wallet, facts as well,
/// both.
#[test]
fn test_adapters_import_a_remote_aggregates_markup_by_its_inputs() {
    let audit = adapters(&descriptors(KINDS), KINDS, &["audit"]).unwrap();
    let imports = markup_imports(&audit);
    assert!(imports.iter().any(|m| m == "Decides"), "{imports:?}");
    assert!(!imports.iter().any(|m| m == "Ingests"), "{imports:?}");
    let buyin = adapters(&descriptors(BUYIN), BUYIN, &["wallet"]).unwrap();
    let imports = markup_imports(&buyin);
    assert!(imports.iter().any(|m| m == "Decides"), "{imports:?}");
    assert!(imports.iter().any(|m| m == "Ingests"), "{imports:?}");
}

/// Why (rulings 628 and 635): every handler is handed a delete and an end, so its
/// file asks about both, and says what to do where nothing is to be done: delete one
/// line. What is below it does nothing. A verdict on them has its default, to act.
#[test]
fn test_a_handlers_file_asks_about_a_delete_and_an_end() {
    let deleted = "// Copies of a deleted stream are yours to erase.\n\
                   unwritten!(\"Nothing to do when a stream is deleted? Delete this line.\");";
    let ended = "unwritten!(\"Nothing to do when a stream ends? Delete this line.\");";
    let booking = scaffold(&descriptors(BOOKING), BOOKING).unwrap();
    let kinds = scaffold(&descriptors(KINDS), KINDS).unwrap();
    for (files, file, context, output, nothing) in [
        (
            &buyin(),
            "default_wallet_table_policy.rs",
            "fn {}(&self, _ctx: &PolicyContext)",
            "Outputs<WalletTablePolicySends>",
            "Ok(Outputs::new())",
        ),
        (
            &booking,
            "default_shipment_booker.rs",
            "async fn {}(&self, _ctx: &ReactorContext)",
            "Outputs<ShipmentBookerSends>",
            "Ok(Outputs::new())",
        ),
        (
            &kinds,
            "default_ledger_view.rs",
            "async fn {}(&mut self, _ctx: &ProjectionContext)",
            "()",
            "Ok(())",
        ),
    ] {
        let source = &file_at(files, file).source;
        // A policy only translates and keeps nothing: it is told of no copies to erase.
        let deleted = match file {
            "default_wallet_table_policy.rs" => deleted.split_once('\n').unwrap().1,
            _ => deleted,
        };
        for (name, marker) in [("stream_deleted", deleted), ("stream_ended", ended)] {
            let asked = format!(
                "{} -> Result<{output}, Bug> {{ {marker} {nothing} }}",
                context.replace("{}", name)
            );
            assert!(flat(source).contains(&flat(&asked)), "{asked}:\n{source}");
        }
        assert!(!source.contains("stream_deleted_verdict"), "{source}");
        // Only a reactor is asked for a verdict, which one line of its proto spares it.
        let spared = source.contains("Set `idempotent: true` in the proto");
        assert_eq!(spared, file == "default_shipment_booker.rs", "{source}");
        syn::parse_file(source).expect("it parses");
        assert!(source.lines().all(|line| line.len() <= 120), "{source}");
    }
    let files = buyin();
    let wallet = &file_at(&files, "default_wallet.rs").source;
    assert!(
        !wallet.contains("stream_"),
        "an aggregate is told of neither"
    );
}

/// The code that `source`, a first implementation, shows in a comment before its own:
/// from its first line on to the brace that ends it.
fn shown_code(source: &str) -> Option<String> {
    let (_, shown) = source.split_once("// impl ")?;
    let lines = shown.lines().map(|line| line.trim_start_matches("//"));
    let lines = lines.map(|line| line.strip_prefix(' ').unwrap_or(line));
    let mut code = String::from("impl ");
    for line in lines {
        code.push_str(line);
        code.push('\n');
        if line == "}" {
            return Some(code);
        }
    }
    None
}

/// Why (ruling 878): an author's first projector or reactor writes a file or a
/// database, whose error is no `Bug`, and nothing said how `?` makes one of it. The
/// code shown is an application's own (angzarr-build-kinds-app), so it compiles. What
/// calls nothing outside is not shown it, and neither is one whose `Bug` is another
/// crate's, where Rust refuses such an impl.
#[test]
fn test_a_projectors_and_a_reactors_file_shows_how_another_error_becomes_a_bug() {
    let compiled = include_str!("../../../angzarr-build-kinds-app/src/default_tally.rs");
    let kinds = scaffold(&descriptors(KINDS), KINDS).unwrap();
    let booking = scaffold(&descriptors(BOOKING), BOOKING).unwrap();
    let shown = |files: &[ScaffoldFile], file| shown_code(&file_at(files, file).source);
    for (files, file) in [
        (&kinds, "default_tally.rs"),
        (&booking, "default_shipment_booker.rs"),
    ] {
        let code = shown(files, file).expect("it shows the code");
        assert!(compiled.contains(&code), "{file}:\n{code}");
    }
    for file in ["default_ledger.rs", "default_ledger_audit_policy.rs"] {
        assert_eq!(shown(&kinds, file), None, "{file}");
    }

    let elsewhere = [("kinds.v1", "kinds_domain::domain")];
    let elsewhere = scaffold_with(&descriptors(KINDS), KINDS, &[], &elsewhere).unwrap();
    assert_eq!(shown(&elsewhere, "default_tally.rs"), None);
}

// ------------------------------------------------------------- --missing

/// Why (ruling 628): a handler written before its file asked about a delete and an end
/// is told by the build's own words how to get both, each once, and a file that has
/// them, or a verdict of its own on them, is left as it is. A reactor's verdict is
/// missed beside the act that it is of.
#[test]
fn test_complete_adds_the_delete_the_end_and_a_verdict_that_a_handler_lacks() {
    let booking = scaffold(&descriptors(BOOKING), BOOKING).unwrap();
    let fresh = file_at(&booking, "default_shipment_booker.rs");
    let gone = ["order_placed_verdict", "stream_deleted", "stream_ended"];
    let mine = gone.iter().fold(fresh.source.clone(), |source, name| {
        let start = source.find(&format!("    async fn {name}(")).unwrap();
        let end = start + source[start..].find("\n    }\n").unwrap() + "\n    }\n".len();
        format!("{}{}", &source[..start], &source[end..])
    });
    let kept = complete(fresh, &mine, Existing::Keep).unwrap();
    assert_eq!(kept.notes.lacks, gone);
    let completed = complete(fresh, &mine, Existing::Complete).unwrap();
    let completed = completed.completed.expect("the three are added");
    for name in gone {
        let written = completed.matches(&format!("async fn {name}(")).count();
        assert_eq!(written, 1, "{name}: {completed}");
    }
    let own = completed.replace(
        "    async fn stream_ended(",
        "    async fn stream_ended_verdict(&self, ctx: &ReactorContext) -> \
         Result<Verdict<Outputs<ShipmentBookerSends>>, Bug> {\n        todo!()\n    }\n\n    \
         async fn stream_ended(",
    );
    assert_ne!(own, completed);
    let settled = complete(fresh, &own, Existing::Complete).unwrap();
    assert_eq!((settled.completed, settled.notes), (None, Notes::default()));
}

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

    fn capture_held(&self, _fact: &CaptureHeld, _ctx: &Context) -> Result<CaptureHeldEmits, Bug> {
        todo!()
    }

    fn refund_captured(&self, _fact: &RefundCaptured, _ctx: &Context) -> Result<RefundCapturedEmits, Bug> {
        todo!()
    }

    fn apply_captured(_state: &mut Self, _event: &Captured) {}

    fn apply_refunded(_state: &mut Self, _event: &Refunded) {}

    fn withdraw(&self, cmd: &Withdraw, _ctx: &Context) -> Result<Deposited, Failed<Unrefusable>> {
        todo!()
    }

    fn snapshot(&self) -> Option<WalletState> {
        None
    }

    fn restore(&mut self, _state: WalletState) -> Result<(), Report> {
        Ok(())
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
         fn hold(\n        &self,\n        _cmd: &Hold,\n        _ctx: &Context,\n    ) -> Result<HoldEmits<Self>, Failed<InsufficientFunds>> {\n        unwritten!(\"Write the decision, then delete this line.\");\n        todo!()\n    }\n\n    \
         fn apply_held(_state: &mut Self, _event: &Held, _page: &PageContext<'_>) {\n        todo!()\n    }\n}",
    );
    assert_eq!(completion.completed, Some(expected));
    assert_eq!(
        completion.notes,
        Notes {
            obsolete: vec!["withdraw".to_string()],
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
    let path = "default_wallet_table_policy.rs";
    let fresh = file_at(&plain, path);
    let start = fresh.source.find("    fn refused(").unwrap();
    let end = start + fresh.source[start..].find("    }\n").unwrap() + "    }\n".len();
    let mine = format!("{}{}", &fresh.source[..start], &fresh.source[end..]);
    let kept = complete(fresh, &mine, Existing::Keep).unwrap();
    assert_eq!(kept.completed, None);
    assert_eq!(kept.notes.lacks, ["refused"]);
    let completed = complete(fresh, &mine, Existing::Complete)
        .unwrap()
        .completed
        .expect("the required callback is added");
    assert!(completed.contains("fn refused("), "{completed}");
}

#[test]
fn test_complete_refuses_a_command_taken_as_a_fact() {
    let files = buyin();
    let fresh = file_at(&files, "default_table.rs");
    let as_fact = fresh
        .source
        .replace("_cmd: &SeatPlayer", "_fact: &SeatPlayer");
    assert_ne!(as_fact, fresh.source);
    assert_eq!(
        complete(fresh, &as_fact, Existing::Keep),
        Err(CodegenError::Use(UseError::InputMismatch {
            path: "default_table.rs".to_string(),
            message: "buyin.v1.SeatPlayer".to_string(),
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
            component: "buyin.v1.Wallet".to_string(),
        }))
    );
}

/// Why: a fault of the generator's own was a panic in the author's build script. It is
/// told as a fault of angzarr, with what the parser says of it.
#[test]
fn a_scaffold_that_is_no_rust_is_told_as_a_fault_of_angzarr() {
    let files = buyin();
    let mut fresh = file_at(&files, "default_wallet.rs").clone();
    let user = std::mem::replace(&mut fresh.source, "impl {".to_string());
    let error = complete(&fresh, &user, Existing::Keep).unwrap_err();
    let is_ours = matches!(&error, CodegenError::Proto(ProtoError::NotRust { ext_err_txt }) if !ext_err_txt.is_empty());
    assert!(is_ours, "{error}");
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
            "    } \n\n    fn hold(\n        &self,\n        _cmd: &Hold,\n        _ctx: &Context,\n    ) -> Result<HoldEmits<Self>, Failed<InsufficientFunds>> {\n        unwritten!(\"Write the decision, then delete this line.\");\n        todo!()\n    }\n\n    \
             fn apply_held(_state: &mut Self, _event: &Held, _page: &PageContext<'_>) {\n        todo!()\n    }\n}\n"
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

/// A function that does not use its input may write it `_: &OrderPlaced`, which names
/// nothing. It is there by its own name: told of as lacking and as no longer declared,
/// it would be added a second time by `--missing`, and the file would not compile.
#[test]
fn a_function_that_leaves_its_input_unnamed_is_present() {
    let booking = scaffold(&descriptors(BOOKING), BOOKING).unwrap();
    let files = [buyin(), booking].concat();
    for path in ["default_wallet.rs", "default_shipment_booker.rs"] {
        let fresh = file_at(&files, path);
        let unnamed = fresh.source.replace("_event: ", "_: ");
        let unnamed = unnamed.replace("_cmd: ", "_: ").replace("_fact: ", "_: ");
        assert_ne!(unnamed, fresh.source);
        for mode in [Existing::Complete, Existing::Keep] {
            let read = complete(fresh, &unnamed, mode).unwrap();
            assert_eq!(read, Completion::default(), "{path}, {mode:?}");
        }
    }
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
