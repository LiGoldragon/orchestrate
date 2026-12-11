# Upgrades

## orchestrate-nexus 1.0.4 and orchestrate-translator 1.0.6: generated greetings

The pair uses Signal 16.0.0 (f8483cd), Nexus 0.17.0 with serving
0.12.0 (7708f8f), and translator 0.13.0 at ec49803. Its translator
serving and client come from 2d7f0e5. The codec is f95ddde with
Protos e1d7e966.

The Nexus and translator greet with the public or meta *call* contract.
Ethos Zero 41 (ab7a180) emits each digest from the call declaration, the shared
translator namespace that supplies the caller, and the ordinary or meta
Signal namespace that supplies the query. The call digests are not the
inner query digests. The public greeting moves from -8280485790279508439
to -5596381191155409201; the meta greeting moves from -739065692955827048
to 3751853959957916260. The four handwritten implementations are gone.
In the ordinary contract the generator also supplies Datom key conversion
and archived comparisons for the string wrappers; their fields do not change.

The previous pair and this pair do not speak matching greetings. Switch
the daemon, translator, launcher, and public and meta text CLIs together.
The text CLIs talk to their translator; the translator greets the daemon.
No separate direct Signal caller was found; Home’s `orchestrate-locks`
snapshot invokes `orchestrate Observe`. There is no change to text
commands, lock records or the Matrix format. The inner contracts are
signal-orchestrate 7.1.0 and meta-signal-orchestrate 8.1.0; the other
workspace members are wire 1.0.4, operation 1.0.5 and matrix 1.1.4.

## orchestrate-nexus 1.0.3 and orchestrate-translator 1.0.5: restart in the same place

After a pair exits on TERM or KILL, its socket files can outlive the
processes. Both the daemon and the translator now use nexus-serving 0.10.1
(nexus `aaf1949`) to reclaim abandoned sockets at bind. No pre-start unlink
is needed. An answering listener is left in place.

The pair and CLIs take translator-serving 0.9.6 and translator-client
0.7.2 (`86999b7`), with their shared translator root 0.11.0
(`834a40c`). Orchestrate's Rust entry points use the new launcher, serving
and printing trait signatures. The other members taking the new pins are
orchestrate-wire 1.0.3, orchestrate-operation 1.0.4 and orchestrate-matrix
1.1.3. The lock store, the two Signal contracts and the CLI arguments are
unchanged from the previous Orchestrate revision.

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
