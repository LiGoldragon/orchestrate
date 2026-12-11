# Upgrades

## orchestrate-matrix 1.1.2, orchestrate-operation 1.0.3, orchestrate-nexus 1.0.2, orchestrate-translator 1.0.4: rustfmt in the gate

The gate now has an `fmt` check, which runs `cargo fmt --all --check`, as translator's
gate does. Six places in these four crates were not rustfmt-clean, and they are
formatted. No behavior changes, and the Matrix format is unchanged. orchestrate-wire is
untouched and stays at 1.0.2.

## orchestrate-wire 1.0.2, orchestrate-matrix 1.1.1, orchestrate-operation 1.0.2, orchestrate-nexus 1.0.1, orchestrate-translator 1.0.3: the published train

Orchestrate is moved onto the same train every other Nexus takes: signal 13.0.0 (5864ab8),
datom-codec 0.40.0 (740e59ca), protos 0.37.0 (e1d7e966), nexus 0.14.0 with
nexus-exchange, nexus-querying and nexus-serving (b2f872e), the translator root 0.9.0
(6b01be2), translator-client 0.6.0 and translator-serving 0.8.0 (ac9fc9b), and the
contracts signal-orchestrate 7.0.1 and meta-signal-orchestrate 8.0.1, which take the
same train. The graph holds one of each.

The Matrix format is unchanged: `Locks`, `Metadata` and `Settings` are the same types.
The generated code derives `datom_codec::Compositional`, and the Ethos files write
their imports as `:orchestrate:[ … ]`, as Ethos Zero 36 asks.

The text budget is read differently. Before, each ordinary text request was parsed
within the budget the Nexus kept, found by one meta Read of the Nexus per request.
translator-serving 0.6.0 and later keep no settings, so every text request, ordinary
and meta, is now parsed within the limits of the bootstrap that started the
translator. A meta `Configure` of the text budget is still kept in the Matrix and read
back by `Read`, but it no longer bounds the ordinary parser. Whether a live budget
returns is still to be decided
(/home/li/primary/flows/437b90/translator-text-budget-problem.md).
