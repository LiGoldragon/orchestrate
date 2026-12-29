# Upgrades

## Orchestrate 1.4.2: Logos

The declarations are now Logos, and Logos Zero 55.0.0 checks the two
committed wire projections at build time. This release pairs with
meta-signal-orchestrate 10.0.1. The greetings and lock store are unchanged
from 1.4.1.

Vision organism 0.1.1 sketches `TextBudget` in its locks example.
Orchestrate does not hold a `TextBudget`; its launcher sets the text limits.

## Orchestrate 1.4.1: ordinary contract pin and the Home cut

All five Orchestrate crates take 1.4.1 to distinguish this build from the
published 1.4.0 night build. The ordinary contract is signal-orchestrate
8.0.1; its Logos move did not change the contract. Meta remains at
meta-signal-orchestrate 10.0.0. No socket contract changes from 1.4.0.
When coming from 1.2.0, update the pair launcher, daemon, translator and
commands together. Direct clients also need the new call contract on both
lanes.

Use the separate Home/CriomOS change prepared on `night/five-95ae5f`, with
both pins set to the accepted Orchestrate revision. It drops the seed
wrapper and its pre-start check and passes the translator directly to the
launcher. The launcher still sets the text limits. Keep the existing Matrix:
the locks remain, and the old budget table is left unread.

Meta `Read` now answers `Unset`; `Seed` and `Configure` are unreadable. A
request during restart can get `Unserved` and be asked again. Longer ordinary
replies now span several lines: scripts should read them as Datoms rather
than compare a single line. Retired forms now receive `Unreadable` rather
than the previous local `RetiredRequest` diagnostic.

## Orchestrate 1.4.0: no Caller in a call

`Call.Query` on both sockets of the Nexus, where it was `Call.{ Caller
Query }`: nothing read the Caller. Both socket greetings move, so the pair
launcher, the daemon and the commands change together, as one package. The
store, the two Signal contracts and every text are those of 1.3.0.

The daemon does not check its bootstrap again. Its launcher checks the name
and what is admitted, and gives its own user; that the place's paths are
absolute and normal is checked by nobody now: write them so. A record of
locks that goes from the store while Orchestrate runs is an error, where it
was answered as no locks held.

## Orchestrate 1.3.0: the text budget is no setting

On the meta contract 10.0.0, which leaves `Read`, answered `Unset`. A
`Configure` or `Seed` is answered `Unreadable`: the text budget was kept and
bounded nothing. The limits a text is read within are the two the launcher
is given, as before, and a change of them is a restart.

The deployment gives the pair launcher `orchestrate-translator` itself. The
seed, the file it was read from and the wrapper that passed it on go; an
argument to `orchestrate-translator` is not read. The public socket is bound
at the start, and the translator no longer waits for the Nexus: a call made
in the first moments of a start is answered `Unserved`.

The store is opened as it is, locks held and all, and the setting's table is
left in the file unread: 1.2.0 opens the same file again.

A direct caller is answered whatever Caller it declares, which Orchestrate
never read; one that was not its own was cut off without an answer.

The command prints an answer as the translator wrote it, over several lines,
where it was read again and laid out on one. A form retired before 1.0.0, as
`Observe.Locks`, is answered `Unreadable` like any other.

## Orchestrate 1.2.0: the new Ethos

Repin the ordinary contract 8.0.0 and meta contract 9.0.0 with Signal
20.0.0, Datom Codec 0.43.0, Protos 0.38.0, Nexus 0.21.0 and the
Translator 0.16.0 train. Ethos Zero 54.0.0 generates
all four greetings from the contract and its imports, and build checks
prove the projection current. Both socket greetings move. The archive
layout and Matrix format stay; no lock or setting is migrated.

Update the pair, daemon and CLIs together on boot. Write each configured
place string bare when it does not need guillemets. The command also
refuses guillemets around a name, path or reason that can stand bare.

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
