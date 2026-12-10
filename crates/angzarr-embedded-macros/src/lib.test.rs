//! What the expansion refuses, and why, by its messages: the
//! `compile_fail` examples pin that each misuse fails to compile; these pin
//! that it fails for its own reason.

use proc_macro2::TokenStream as Tokens;
use quote::quote;

use super::{expand_aggregate, flow, Flow, Kind};

/// The aggregate expansion's error for `item`, under `attr`.
fn refused(kind: Kind, attr: Tokens, item: Tokens) -> String {
    match expand_aggregate(attr, item, kind) {
        Ok(_) => panic!("expanded, but should be refused"),
        Err(error) => error.to_string(),
    }
}

fn lamp(item: Tokens) -> String {
    refused(Kind::Aggregate, quote!(aggregate = "lamp"), item)
}

#[test]
fn a_second_handler_for_one_type_is_refused() {
    let error = lamp(quote! {
        impl Lamp {
            #[handles_cmd(On)]
            fn on(&self, cmd: On, ctx: &Context) -> Result<Lit, Failed<Unrefusable>> { todo!() }
            #[handles_fact(On)]
            fn on_again(&self, fact: On, ctx: &Context) -> Result<FactEmit<Self>, Bug> { todo!() }
        }
    });
    assert!(error.contains("a second handler for this type"), "{error}");
}

/// A command that lists no refusal cannot refuse (decision 14.95): a
/// handler of it failing with a rejection of its own is refused.
#[test]
fn a_command_listing_no_refusal_that_refuses_is_refused() {
    let error = lamp(quote! {
        impl Lamp {
            #[handles_cmd(On)]
            fn on(&self, cmd: On, ctx: &Context) -> Result<Lit, Failed<Unrefusable>> { todo!() }
            #[handles_cmd(Off)]
            fn off(&self, cmd: Off, ctx: &Context) -> Result<Dark, WireError> { todo!() }
        }
    });
    assert!(
        error.contains("a command that lists no refusal cannot refuse"),
        "{error}"
    );
}

/// A command that lists no refusal fails with `Failed<Unrefusable>`, and
/// the aggregate's rejection is a typed refusal.
#[test]
fn a_command_listing_no_refusal_fails_unrefusable() {
    let expanded = expand_aggregate(
        quote!(aggregate = "lamp"),
        quote! {
            impl Lamp {
                #[handles_cmd(On)]
                fn on(&self, cmd: On, ctx: &Context) -> Result<Lit, Failed<Unrefusable>> { todo!() }
            }
        },
        Kind::Aggregate,
    )
    .expect("expands")
    .to_string();
    assert!(
        expanded.contains("type Rejection = :: angzarr_embedded :: markup :: TypedRefusal"),
        "{expanded}"
    );
}

/// Only a `Failed` of one argument is looked through: another wrapper, or
/// a `Failed` of two, is the refusal it names, and refused.
#[test]
fn only_a_failed_of_one_argument_is_looked_through() {
    for error_type in [
        quote!(Unfailed<Unrefusable>),
        quote!(Failed<Unrefusable, Other>),
    ] {
        let error = lamp(quote! {
            impl Lamp {
                #[handles_cmd(On)]
                fn on(&self, cmd: On, ctx: &Context) -> Result<Lit, #error_type> { todo!() }
            }
        });
        assert!(
            error.contains("a command that lists no refusal cannot refuse"),
            "{error_type}: {error}"
        );
    }
}

#[test]
fn a_refusing_handler_may_fail_with_its_choice() {
    expand_aggregate(
quote!(aggregate = "lamp"),
        quote! {
            impl Lamp {
                #[handles_cmd(On, refuses(Burnt))]
                fn on(&self, cmd: On, ctx: &Context) -> Result<Lit, Failed<Refuses<Self, On>>> { todo!() }
            }
        },
        Kind::Aggregate,
    )
    .expect("expands");
}

#[test]
fn a_refusing_handler_failing_with_another_is_refused() {
    let error = lamp(quote! {
        impl Lamp {
            #[handles_cmd(On, refuses(Burnt))]
            fn on(&self, cmd: On, ctx: &Context) -> Result<Lit, Failed<Burnt>> { todo!() }
        }
    });
    assert!(
        error.contains("`Result<_, Failed<Refuses<Self, Cmd>>>`"),
        "{error}"
    );
}

#[test]
fn a_handler_taking_mut_self_is_refused() {
    let error = lamp(quote! {
        impl Lamp {
            #[handles_cmd(On)]
            fn on(&mut self, cmd: On, ctx: &Context) -> Result<Lit, Failed<Unrefusable>> { todo!() }
        }
    });
    assert!(error.contains("a handler takes `&self`"), "{error}");
}

#[test]
fn a_handler_taking_self_by_value_is_refused() {
    let error = lamp(quote! {
        impl Lamp {
            #[handles_cmd(On)]
            fn on(self, cmd: On, ctx: &Context) -> Result<Lit, Failed<Unrefusable>> { todo!() }
        }
    });
    assert!(error.contains("a handler takes `&self`"), "{error}");
}

#[test]
fn an_applier_taking_self_is_refused() {
    let error = lamp(quote! {
        impl Lamp {
            #[applies(Lit)]
            fn lit(&self, event: Lit) {}
        }
    });
    assert!(error.contains("an applier takes `&mut self`"), "{error}");
}

#[test]
fn a_command_handler_without_a_result_is_refused() {
    let error = lamp(quote! {
        impl Lamp {
            #[handles_cmd(On)]
            fn on(&self, cmd: On, ctx: &Context) -> Option<Lit> { todo!() }
        }
    });
    assert!(
        error.contains("a command handler returns `Result<_, Failed<Unrefusable>>`"),
        "{error}"
    );
}

#[test]
fn a_refusing_handler_whose_err_is_not_its_choice_is_refused() {
    let error = lamp(quote! {
        impl Lamp {
            #[handles_cmd(On, refuses(Burnt))]
            fn on(&self, cmd: On, ctx: &Context) -> Result<Lit, Burnt> { todo!() }
        }
    });
    assert!(error.contains("`Result<_, Refuses<Self, Cmd>>`"), "{error}");
}

#[test]
fn a_fact_handler_returning_a_result_is_refused() {
    let error = lamp(quote! {
        impl Lamp {
            #[handles_fact(Cut)]
            fn cut(&self, fact: Cut, ctx: &Context) -> Result<Dark, Infallible> { todo!() }
        }
    });
    assert!(
        error.contains("a fact handler returns `Result<FactEmit<Self>, Bug>`"),
        "{error}"
    );
}

/// A fact's handler returns `Result<FactEmit<Self>, Bug>`: the router's
/// types, its one failure a bug.
#[test]
fn a_fact_handler_returning_a_fact_emit_is_accepted() {
    let expanded = expand_aggregate(
        quote!(aggregate = "lamp"),
        quote! {
            impl Lamp {
                #[handles_fact(Cut)]
                fn cut(&self, fact: Cut, ctx: &Context) -> Result<FactEmit<Self>, Bug> { todo!() }
            }
        },
        Kind::Aggregate,
    )
    .expect("expands")
    .to_string();
    assert!(expanded.contains(". on_fact ("), "{expanded}");
    assert!(expanded.contains("Ingests < Cut >"), "{expanded}");
}

/// The kind is the attribute's, not the return type's: an `Emit` is a
/// command's, and a fact's handler returning one is refused, saying why.
#[test]
fn a_fact_handler_returning_an_emit_is_refused() {
    for output in [
        quote!(Emit<Self>),
        quote!(Result<Emit<Self>, Bug>),
        quote!(Record<Self>),
    ] {
        let error = lamp(quote! {
            impl Lamp {
                #[handles_fact(Cut)]
                fn cut(&self, fact: Cut, ctx: &Context) -> #output { todo!() }
            }
        });
        assert!(
            error.contains("a fact handler returns `Result<FactEmit<Self>, Bug>`"),
            "{error}"
        );
    }
}

/// A fact is never refused: a `Refuses` (or any error but a `Bug`) in its
/// return is refused.
#[test]
fn a_fact_handler_failing_with_a_refusal_is_refused() {
    for error_type in [
        quote!(Refuses<Self, Cut>),
        quote!(Failed<Unrefusable>),
        quote!(Infallible),
    ] {
        let error = lamp(quote! {
            impl Lamp {
                #[handles_fact(Cut)]
                fn cut(&self, fact: Cut, ctx: &Context) -> Result<FactEmit<Self>, #error_type> {
                    todo!()
                }
            }
        });
        assert!(error.contains("a fact cannot be refused"), "{error}");
        assert!(error.contains("`Bug`"), "{error}");
    }
}

/// A command handler returning a fact's types is refused as a command
/// handler is: it lists no refusal, so it fails `Failed<Unrefusable>`.
#[test]
fn a_command_handler_returning_a_fact_emit_is_refused() {
    let error = lamp(quote! {
        impl Lamp {
            #[handles_cmd(On)]
            fn on(&self, cmd: On, ctx: &Context) -> Result<FactEmit<Self>, Bug> { todo!() }
        }
    });
    assert!(
        error.contains("a command that lists no refusal cannot refuse"),
        "{error}"
    );
}

/// The expansion of `marker` (`handles_cmd` or `handles_fact`) on a method
/// with `signature`, in an aggregate or a process manager.
fn handled(kind: Kind, marker: &str, args: Tokens, signature: Tokens) -> Result<String, String> {
    let attr = match kind {
        Kind::Aggregate => quote!(aggregate = "lamp"),
        Kind::ProcessManager => quote!(aggregate = "timer"),
    };
    let marker = quote::format_ident!("{marker}");
    expand_aggregate(
        attr,
        quote! {
            impl Lamp {
                #[#marker(#args)]
                #signature
            }
        },
        kind,
    )
    .map(|expanded| expanded.to_string())
    .map_err(|error| error.to_string())
}

/// A command handler's signature and a fact handler's, for `handled`.
fn command_signature() -> Tokens {
    quote!(
        fn cut(&self, cmd: Cut, ctx: &Context) -> Result<Emit<Self>, Failed<Unrefusable>> {
            todo!()
        }
    )
}

fn fact_signature() -> Tokens {
    quote!(
        fn cut(&self, fact: Cut, ctx: &Context) -> Result<FactEmit<Self>, Bug> {
            todo!()
        }
    )
}

/// The attribute names the kind: the same message under `handles_cmd` is
/// a command's route and under `handles_fact` a fact's.
#[test]
fn handles_cmd_routes_a_command_and_handles_fact_a_fact() {
    let command = handled(
        Kind::Aggregate,
        "handles_cmd",
        quote!(Cut),
        command_signature(),
    )
    .expect("expands");
    assert!(command.contains(". on_command ("), "{command}");
    assert!(!command.contains(". on_fact ("), "{command}");
    assert!(command.contains("Decides < Cut >"), "{command}");
    let fact = handled(
        Kind::Aggregate,
        "handles_fact",
        quote!(Cut),
        fact_signature(),
    )
    .expect("expands");
    assert!(fact.contains(". on_fact ("), "{fact}");
    assert!(!fact.contains(". on_command ("), "{fact}");
    assert!(fact.contains("Ingests < Cut >"), "{fact}");
}

/// The fact's route decodes with the router's bug conversion and answers
/// the router's `FactEmit` (`markup::run_fact`).
#[test]
fn a_fact_route_runs_through_run_fact() {
    let fact = handled(
        Kind::Aggregate,
        "handles_fact",
        quote!(Cut),
        fact_signature(),
    )
    .expect("expands");
    assert!(fact.contains("run_fact :: < Lamp , Cut >"), "{fact}");
}

/// An argument that does not apply to the kind is refused, naming it.
#[test]
fn refuses_on_a_fact_is_refused_naming_the_kind() {
    let error = handled(
        Kind::Aggregate,
        "handles_fact",
        quote!(Cut, refuses(Burnt)),
        fact_signature(),
    )
    .expect_err("refused");
    assert!(error.contains("a fact handler"), "{error}");
    assert!(error.contains("`refuses`"), "{error}");
}

#[test]
fn rooted_by_on_a_fact_is_refused_naming_the_kind() {
    let error = handled(
        Kind::Aggregate,
        "handles_fact",
        quote!(Cut, rooted_by = key),
        fact_signature(),
    )
    .expect_err("refused");
    assert!(error.contains("a fact handler"), "{error}");
    assert!(error.contains("`rooted_by`"), "{error}");
}

#[test]
fn starts_on_an_aggregate_is_refused_naming_the_kind() {
    for (marker, signature, kind) in [
        ("handles_cmd", command_signature(), "command handler"),
        ("handles_fact", fact_signature(), "fact handler"),
    ] {
        let error =
            handled(Kind::Aggregate, marker, quote!(Cut, starts), signature).expect_err("refused");
        assert!(error.contains("`starts` is a process manager's"), "{error}");
        assert!(error.contains(kind), "{error}");
    }
}

#[test]
fn starts_on_a_process_manager_is_accepted_for_both_kinds() {
    for (marker, signature) in [
        ("handles_cmd", command_signature()),
        ("handles_fact", fact_signature()),
    ] {
        let expanded =
            handled(Kind::ProcessManager, marker, quote!(Cut, starts), signature).expect("expands");
        assert!(
            expanded.contains("const STARTS : & 'static [:: angzarr_embedded :: markup :: TypeName] = & [:: angzarr_embedded :: markup :: TypeName :: of :: << Cut as"),
            "{expanded}"
        );
    }
}

/// A command handler still holds to its refusals.
#[test]
fn a_command_is_held_to_its_refusals() {
    let error = handled(
        Kind::Aggregate,
        "handles_cmd",
        quote!(Cut),
        quote!(
            fn cut(&self, cmd: Cut, ctx: &Context) -> Result<Emit<Self>, Burnt> {
                todo!()
            }
        ),
    )
    .expect_err("refused");
    assert!(
        error.contains("a command that lists no refusal cannot refuse"),
        "{error}"
    );
}

/// A second handler for one type is refused across the two attributes.
#[test]
fn the_two_attributes_share_the_one_handler_per_type_rule() {
    let error = lamp(quote! {
        impl Lamp {
            #[handles_cmd(On)]
            fn on(&self, cmd: On, ctx: &Context) -> Result<Emit<Self>, Failed<Unrefusable>> { todo!() }
            #[handles_fact(On)]
            fn on_again(&self, fact: On, ctx: &Context) -> Result<FactEmit<Self>, Bug> { todo!() }
        }
    });
    assert!(error.contains("a second handler for this type"), "{error}");
}

/// A process manager's `starting_types` (the descriptor's, when the
/// generator gives them) is cross-checked against its `starts` markers; with
/// none given, nothing is checked.
fn timer(args: Tokens) -> Result<String, String> {
    expand_aggregate(
quote!(aggregate = "timer", #args),
        quote! {
            impl Timer {
                #[handles_cmd(Start, starts)]
                fn start(&self, cmd: Start, ctx: &Context) -> Result<Emit<Self>, Failed<Unrefusable>> { todo!() }
                #[handles_fact(Lapse, starts)]
                fn lapse(&self, fact: Lapse, ctx: &Context) -> Result<FactEmit<Self>, Bug> { todo!() }
                #[handles_fact(Ring)]
                fn ring(&self, fact: Ring, ctx: &Context) -> Result<FactEmit<Self>, Bug> { todo!() }
            }
        },
        Kind::ProcessManager,
    )
    .map(|expanded| expanded.to_string())
    .map_err(|error| error.to_string())
}

#[test]
fn starting_types_that_agree_with_the_starts_markers_expand() {
    timer(quote!(starting_types = [Lapse, wire::Start])).expect("expands");
}

#[test]
fn without_starting_types_the_starts_markers_are_not_cross_checked() {
    timer(quote!()).expect("expands");
}

#[test]
fn a_starting_type_no_input_starts_is_refused() {
    let error = timer(quote!(starting_types = [Start, Lapse, Ring])).expect_err("refused");
    assert!(error.contains("`Ring`"), "{error}");
    assert!(error.contains("`starts`"), "{error}");
}

#[test]
fn a_starts_marker_the_starting_types_omit_is_refused() {
    let error = timer(quote!(starting_types = [Start])).expect_err("refused");
    assert!(error.contains("`Lapse`"), "{error}");
    assert!(error.contains("starting_types"), "{error}");
}

#[test]
fn starting_types_on_an_aggregate_is_refused() {
    let error = refused(
        Kind::Aggregate,
        quote!(aggregate = "lamp", starting_types = [On]),
        quote! {
            impl Lamp {
                #[handles_cmd(On)]
                fn on(&self, cmd: On, ctx: &Context) -> Result<Emit<Self>, Failed<Unrefusable>> { todo!() }
            }
        },
    );
    assert!(
        error.contains("`starting_types` is a process manager's"),
        "{error}"
    );
}

/// An aggregate takes no `#[on_refused]`: a refusal reaches the policy's
/// ReactToRefusal callback, never an aggregate.
#[test]
fn an_on_refused_on_an_aggregate_is_refused() {
    for marker in [quote!(#[on_refused]), quote!(#[on_refused(On)])] {
        let error = lamp(quote! {
            impl Lamp {
                #marker
                fn on_refused(&self, refused: &Refused) -> Result<Dark, Infallible> { todo!() }
            }
        });
        assert!(
            error.contains("an aggregate has no `#[on_refused]`"),
            "{error}"
        );
    }
}

#[test]
fn starts_on_an_aggregate_is_refused() {
    let error = lamp(quote! {
        impl Lamp {
            #[handles_cmd(On, starts)]
            fn on(&self, cmd: On, ctx: &Context) -> Result<Lit, Failed<Unrefusable>> { todo!() }
        }
    });
    assert!(error.contains("`starts` is a process manager's"), "{error}");
}

#[test]
fn starts_on_an_applier_is_refused() {
    let error = refused(
        Kind::ProcessManager,
        quote!(aggregate = "timer"),
        quote! {
            impl Timer {
                #[applies(Rang, starts)]
                fn rang(&mut self, event: Rang) {}
            }
        },
    );
    assert!(
        error.contains("`starts` marks a process manager's command or fact handler only"),
        "{error}"
    );
}

#[test]
fn refuses_on_a_fact_handler_is_refused() {
    let error = lamp(quote! {
        impl Lamp {
            #[handles_fact(Cut, refuses(Burnt))]
            fn cut(&self, fact: Cut, ctx: &Context) -> Result<FactEmit<Self>, Bug> { todo!() }
        }
    });
    assert!(error.contains("a fact is never refused"), "{error}");
}

#[test]
fn a_process_manager_marking_no_input_starts_declares_no_starting_type() {
    let expanded = expand_aggregate(
        quote!(aggregate = "timer"),
        quote! {
            impl Timer {
                #[handles_fact(Ring)]
                fn ring(&self, fact: Ring, ctx: &Context) -> Result<FactEmit<Self>, Bug> { todo!() }
            }
        },
        Kind::ProcessManager,
    )
    .expect("expands")
    .to_string();
    // The kernel's start rule refuses every input for a stream with no
    // instance, of a type that starts none: the expansion routes the fact
    // and declares no starting input.
    assert!(expanded.contains(". on_fact ("), "{expanded}");
    assert!(
        expanded.contains(
            "const STARTS : & 'static [:: angzarr_embedded :: markup :: TypeName] = & [] ;"
        ),
        "{expanded}"
    );
}

/// The policy whose impl is `item`, expanded, or why not.
fn policy(item: Tokens) -> Result<String, String> {
    flow(
        quote!(name = "s", sources = [A], target = B, sends = [On]),
        item,
        Flow::Policy,
    )
    .map(|expanded| expanded.to_string())
    .map_err(|error| error.to_string())
}

/// A policy's one ReactToRefusal callback is its `on_refused` (decision 14.89);
/// with none, the trait's default answers every refusal a bug.
#[test]
fn a_policys_one_translate_callback_is_its_on_refused() {
    let translating = policy(quote! {
        impl S {
            #[on_refused]
            fn refused(&self, refused: &Refused) -> Result<Lost, Infallible> { todo!() }
        }
    })
    .expect("expands");
    assert!(translating.contains("fn on_refused"), "{translating}");
    assert!(
        translating.contains("< S > :: refused (self , refused)"),
        "{translating}"
    );
    let silent = policy(quote!(impl S {})).expect("expands");
    assert!(!silent.contains("fn on_refused"), "{silent}");
}

/// A second callback, one naming a command, one also an `#[on_event]`, and
/// one of another shape are refused.
#[test]
fn a_policys_translate_callback_is_one_of_its_shape() {
    let cases = [
        (
            quote! {
                impl S {
                    #[on_refused]
                    fn refused(&self, refused: &Refused) -> Result<Lost, Infallible> { todo!() }
                    #[on_refused]
                    fn again(&self, refused: &Refused) -> Result<Lost, Infallible> { todo!() }
                }
            },
            "a second ReactToRefusal callback: `refused`",
        ),
        (
            quote! {
                impl S {
                    #[on_refused(On)]
                    fn refused(&self, refused: &Refused) -> Result<Lost, Infallible> { todo!() }
                }
            },
            "`#[on_refused]`, with no arguments",
        ),
        (
            quote! {
                impl S {
                    #[on_event(Rang)]
                    #[on_refused]
                    fn refused(&self, refused: &Refused) -> Result<Lost, Infallible> { todo!() }
                }
            },
            "a method takes one marker",
        ),
        (
            quote! {
                impl S {
                    #[on_refused]
                    fn refused(&self) -> Result<Lost, Infallible> { todo!() }
                }
            },
            "takes `&self` and the refusal",
        ),
        (
            quote! {
                impl S {
                    #[on_refused]
                    fn refused(&self, refused: &Refused) -> Lost { todo!() }
                }
            },
            "returns `Result<Fact, E>`",
        ),
    ];
    for (item, why) in cases {
        let error = policy(item).expect_err("refused");
        assert!(error.contains(why), "{why}: {error}");
    }
}

/// A policy lists what it sends (decision 14.126): `sends = [..]` is its
/// `SENDS`, each type's wire name; leaving it out, or naming anything but
/// a list of types, is refused.
#[test]
fn a_policys_sends_are_its_listed_types() {
    let expanded = flow(
        quote!(name = "s", sources = [A], target = B, sends = [On, x::Off]),
        quote!(impl S {}),
        Flow::Policy,
    )
    .expect("expands")
    .to_string();
    assert!(expanded.contains("const SENDS"), "{expanded}");
    assert!(expanded.contains("< On as"), "{expanded}");
    assert!(expanded.contains("< x :: Off as"), "{expanded}");
    for attr in [
        quote!(name = "s", sources = [A], target = B),
        quote!(name = "s", sources = [A], target = B, sends = On),
        quote!(name = "s", sources = [A], target = B, sends = [1]),
    ] {
        let error = flow(attr.clone(), quote!(impl S {}), Flow::Policy)
            .expect_err("refused")
            .to_string();
        assert!(
            error.contains("`sends = [<command or fact>"),
            "{attr}: {error}"
        );
    }
}

/// A policy reads the events of each of its sources (decision 14.118):
/// one source is its `Sources`, several a tuple of them; no list, an empty
/// one, and anything but types in it are refused.
#[test]
fn a_policys_sources_are_a_list_of_domain_types() {
    let expand = |attr: Tokens| {
        flow(attr, quote!(impl S {}), Flow::Policy).map(|expanded| expanded.to_string())
    };
    let one = expand(quote!(name = "s", sources = [A], target = B, sends = [])).expect("one");
    assert!(one.contains("type Sources = A ;"), "{one}");
    let two = expand(quote!(
        name = "s",
        sources = [A, x::C],
        target = B,
        sends = []
    ))
    .expect("two");
    assert!(two.contains("type Sources = (A , x :: C ,) ;"), "{two}");
    for attr in [
        quote!(name = "s", source = A, target = B, sends = []),
        quote!(name = "s", sources = A, target = B, sends = []),
        quote!(name = "s", sources = [], target = B, sends = []),
        quote!(name = "s", sources = [1], target = B, sends = []),
    ] {
        let error = expand(attr.clone()).expect_err("refused").to_string();
        assert!(error.contains("`sources = [<aggregate>"), "{attr}: {error}");
    }
}

#[test]
fn a_flow_argument_that_is_not_key_value_is_refused() {
    let error = flow(
        quote!(name = "s", sources = [A], target = B, translate(On)),
        quote!(impl S {}),
        Flow::Policy,
    )
    .expect_err("refused")
    .to_string();
    assert!(
        error.contains("take `key = value` arguments only"),
        "{error}"
    );
}

#[test]
fn an_unknown_flow_argument_names_the_usage() {
    let policy = flow(
        quote!(name = "s", sources = [A], sink = B),
        quote!(impl S {}),
        Flow::Policy,
    )
    .expect_err("refused")
    .to_string();
    assert!(policy.contains("#[policy] takes `name"), "{policy}");
    let projector = flow(
        quote!(name = "p", target = A),
        quote!(impl P {}),
        Flow::Projector,
    )
    .expect_err("refused")
    .to_string();
    assert!(
        projector.contains("#[projector] takes `name"),
        "{projector}"
    );
}

/// A projector's sources are a list, each a domain type or a name: one
/// `source`, a bare type, an empty list and anything else in the list are
/// refused.
#[test]
fn a_projectors_sources_are_a_list_of_aggregates() {
    let refused = |attr: Tokens| {
        flow(attr, quote!(impl P {}), Flow::Projector)
            .expect_err("refused")
            .to_string()
    };
    for attr in [
        quote!(name = "p", source = A),
        quote!(name = "p", sources = A),
        quote!(name = "p", sources = [1]),
    ] {
        let error = refused(attr.clone());
        assert!(
            error.contains("`sources = [<domain type"),
            "{attr}: {error}"
        );
    }
    let error = refused(quote!(name = "p", sources = []));
    assert!(error.contains("at least one source aggregate"), "{error}");
}

/// Each source is its name: a string as written, a type as its
/// `Aggregate::NAME`, in order.
#[test]
fn a_projectors_sources_are_named_in_order() {
    let expanded = flow(
        quote!(name = "p", sources = [Wallet, "lamp"]),
        quote!(impl P {}),
        Flow::Projector,
    )
    .expect("expanded")
    .to_string();
    let wallet = quote!(<Wallet as ::angzarr_embedded::Aggregate>::NAME).to_string();
    let sources =
        format!("const SOURCES : & 'static [& 'static str] = & [{wallet} , \"lamp\" ,] ;");
    assert!(expanded.contains(&sources), "{expanded}");
}

/// `lamp`'s aggregate expansion of `item`, which must expand.
fn expanded(kind: Kind, item: Tokens) -> String {
    expand_aggregate(quote!(aggregate = "lamp"), item, kind)
        .expect("expands")
        .to_string()
}

/// A command's conflict mode (decision 14.122) is declared on its marker
/// and reaches its descriptor, which the coordinator judges a stale
/// command by.
#[test]
fn a_commands_conflict_mode_reaches_its_descriptor() {
    let expansion = expanded(
        Kind::Aggregate,
        quote! {
            impl Lamp {
                #[handles_cmd(On, conflict = COMMUTATIVE)]
                fn on(&self, cmd: On, ctx: &Context) -> Result<Lit, Failed<Unrefusable>> { todo!() }
                #[handles_cmd(Off)]
                fn off(&self, cmd: Off, ctx: &Context) -> Result<Dark, Failed<Unrefusable>> { todo!() }
            }
        },
    );
    assert!(
        expansion.contains("ConflictMode :: Commutative as i32"),
        "{expansion}"
    );
    assert!(
        expansion.contains("ConflictMode :: Unspecified as i32"),
        "{expansion}"
    );
}

/// Events declared commuting on both sides (the owner's ruling Q8) reach
/// the aggregate's event descriptors, each naming the other.
#[test]
fn a_pair_declared_on_both_sides_reaches_the_event_descriptors() {
    let expansion = expanded(
        Kind::Aggregate,
        quote! {
            impl Lamp {
                #[applies(Lit, commutes_with(Dimmed))]
                fn lit(&mut self, event: Lit) {}
                #[applies(Dimmed, commutes_with(Lit))]
                fn dimmed(&mut self, event: Dimmed) {}
            }
        },
    );
    assert!(expansion.contains("fn events ()"), "{expansion}");
    assert!(expansion.contains("commutes_with"), "{expansion}");
}

/// A pair declared on one side only is a slip (the owner's ruling Q8):
/// refused, naming both events and the exact declaration to add.
#[test]
fn a_pair_declared_on_one_side_is_refused_naming_the_declaration_to_add() {
    let error = lamp(quote! {
        impl Lamp {
            #[applies(Lit, commutes_with(Dimmed))]
            fn lit(&mut self, event: Lit) {}
            #[applies(Dimmed)]
            fn dimmed(&mut self, event: Dimmed) {}
        }
    });
    assert!(error.contains("`Lit` commutes with `Dimmed`"), "{error}");
    assert!(
        error.contains("add `commutes_with(Lit)` to `#[applies(Dimmed)]`"),
        "{error}"
    );
}

/// A window holds the stream's own events, so a pair names two of the
/// aggregate's own (C-1049).
#[test]
fn a_commuting_event_not_its_own_is_refused() {
    let error = lamp(quote! {
        impl Lamp {
            #[applies(Lit, commutes_with(Paid))]
            fn lit(&mut self, event: Lit) {}
        }
    });
    assert!(
        error.contains("`Paid` is not an event this aggregate applies"),
        "{error}"
    );
}

/// Conflict modes are an aggregate's only (decision 14.122; C-1050): a
/// process manager declares neither a mode nor a commuting pair, and a
/// fact, never stale, takes no mode.
#[test]
fn a_conflict_declaration_where_it_means_nothing_is_refused() {
    let pm = refused(
        Kind::ProcessManager,
        quote!(aggregate = "lamp"),
        quote! {
            impl Lamp {
                #[applies(Lit, commutes_with(Lit))]
                fn lit(&mut self, event: Lit) {}
            }
        },
    );
    assert!(pm.contains("an aggregate's only"), "{pm}");
    let fact = lamp(quote! {
        impl Lamp {
            #[handles_fact(Power, conflict = COMMUTATIVE)]
            fn power(&self, fact: Power, ctx: &Context) -> Result<FactEmit<Self>, Bug> { todo!() }
        }
    });
    assert!(fact.contains("a command's"), "{fact}");
}

/// AGGREGATE_HANDLES hands the handler the window, answered only through
/// it (C-1048): the command is declared in that mode, and its handler is
/// run with the window the kernel read.
#[test]
fn an_aggregate_handles_command_is_run_with_its_window() {
    let expansion = expanded(
        Kind::Aggregate,
        quote! {
            impl Lamp {
                #[handles_cmd(On, conflict = AGGREGATE_HANDLES)]
                fn on(
                    &self,
                    cmd: On,
                    window: WindowOf<Self>,
                    ctx: &Context,
                ) -> Result<Resolved<Lit>, Failed<Unrefusable>> { todo!() }
            }
        },
    );
    assert!(
        expansion.contains("ConflictMode :: AggregateHandles as i32"),
        "{expansion}"
    );
    assert!(expansion.contains("windowed :: <"), "{expansion}");
}

/// The window is the AGGREGATE_HANDLES handler's to resolve: a handler of
/// that mode taking no window, or answering anything but a `Resolved`, is
/// refused naming the shape; a handler of another mode answering a
/// `Resolved` has no window to resolve and is refused too.
#[test]
fn an_aggregate_handles_handler_takes_the_window_and_answers_through_it() {
    let no_window = lamp(quote! {
        impl Lamp {
            #[handles_cmd(On, conflict = AGGREGATE_HANDLES)]
            fn on(&self, cmd: On, ctx: &Context) -> Result<Resolved<Lit>, Failed<Unrefusable>> { todo!() }
        }
    });
    assert!(
        no_window.contains("`window: WindowOf<Self>`"),
        "{no_window}"
    );
    let unresolved = lamp(quote! {
        impl Lamp {
            #[handles_cmd(On, conflict = AGGREGATE_HANDLES)]
            fn on(&self, cmd: On, window: WindowOf<Self>, ctx: &Context) -> Result<Lit, Failed<Unrefusable>> { todo!() }
        }
    });
    assert!(unresolved.contains("`Resolved`"), "{unresolved}");
    let strict = lamp(quote! {
        impl Lamp {
            #[handles_cmd(On)]
            fn on(&self, cmd: On, window: WindowOf<Self>, ctx: &Context) -> Result<Resolved<Lit>, Failed<Unrefusable>> { todo!() }
        }
    });
    assert!(strict.contains("AGGREGATE_HANDLES"), "{strict}");
}
