//! Orchestrate's sockets, served by the serving every Nexus shares
//! (`nexus-serving`).
//!
//! The Matrix is opened first, then the meta socket alone is bound. The public
//! socket, Orchestrate's direct binary ordinary endpoint, is bound and
//! published only once the Matrix holds a text budget: at once when it already
//! holds one, or else by the first meta answer that leaves one held (Seeded,
//! Kept or Configured), before that answer is sent. Until then no public
//! socket file exists, so nothing ordinary is reachable before the
//! deployment's first valid value, and the translator, which serves only after
//! its seed is answered, finds the public socket already there (ruling a8c9;
//! the foundation's own order: "the public socket, bound once the Nexus is
//! configured"). The ordinary chart is unchanged: it has no NotReady and no
//! Configure. Both sockets answer each exchange once, from the one owner,
//! `Orchestrate`, which takes one signal at a time under its own lock. Neither
//! contract has a subscription, so no stream frame is ever carried: the state
//! and change of both are uninhabited.

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use nexus_exchange::Named;
use nexus_serving::{
    ConnectionServing, Listeners, Listening, MetaAnswering, MetaServing, NexusBootstrap,
    PeerAdmitting, PublicServing, Reply, SubscriptionClosing, TransportBounded,
};
use orchestrate_operation::{Opening, Operating, Orchestrate};
use orchestrate_wire::{meta_call, public_call, Naming, OrchestrateNexus, ValidAdmission};

/// One public connection, served with the Dispatcher's bodies.
pub type PublicConnection = nexus_serving::PublicConnection<Dispatcher>;

/// One meta connection, served with the MetaDispatcher's body.
pub type MetaConnection = nexus_serving::MetaConnection<MetaDispatcher>;

/// Who a public connection was admitted as: the paired translator, whose
/// Caller is the one it observed, or a direct peer, whose declared Caller must
/// be the connection's own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicAuthority {
    Translator,
    Direct,
}

/// The public socket admits every peer: a Nexus keeps nobody out.
pub struct Admitting;

impl PeerAdmitting for Admitting {
    type Authority = PublicAuthority;

    fn translator() -> PublicAuthority {
        PublicAuthority::Translator
    }

    fn peer(&self, _caller: &translator::Caller) -> Option<PublicAuthority> {
        Some(PublicAuthority::Direct)
    }
}

/// The transport the public socket is served within: the bootstrap's
/// admission deadline and frame capacity.
pub struct Transport {
    admission: ValidAdmission,
}

impl From<ValidAdmission> for Transport {
    fn from(admission: ValidAdmission) -> Self {
        Self { admission }
    }
}

impl TransportBounded for Transport {
    fn transport_timeout(&self) -> Duration {
        self.admission.deadline
    }

    fn frame_capacity(&self) -> signal::FrameCapacity {
        signal::FrameCapacity::from(self.admission.frame_capacity)
    }
}

/// The public socket's bodies: every exchange is a Call carrying its Caller,
/// admitted under the connection's authority, and operated on `Orchestrate`.
#[derive(Clone)]
pub struct Dispatcher {
    orchestrate: Arc<Orchestrate>,
    transport: Arc<Transport>,
}

impl PublicServing for Dispatcher {
    type Component = OrchestrateNexus;
    type Query = public_call::Input;
    type Response = public_call::Output;
    type Output = public_call::Output;
    /// No subscription: the stream's state and change are uninhabited.
    type State = Infallible;
    type Change = Infallible;
    type Configuration = Transport;
    type Authority = PublicAuthority;
    /// An exchange is answered the same for everyone admitted.
    type Grant = ();
    type Input = orchestrate::Input;

    fn configuration(&self) -> Option<Arc<Transport>> {
        Some(Arc::clone(&self.transport))
    }

    /// The paired translator carries the Caller it observed; a direct peer's
    /// declared Caller must be the connection's own, or the connection ends
    /// unanswered.
    fn admitted(
        &self,
        authority: &PublicAuthority,
        caller: &translator::Caller,
        query: public_call::Input,
    ) -> Option<((), orchestrate::Input)> {
        let public_call::Input::Call(call) = query;
        if *authority == PublicAuthority::Direct
            && (call.caller.user_id != caller.user_id
                || call.caller.process_id != caller.process_id)
        {
            eprintln!(
                "{} public request failed: declared caller does not match live peer",
                OrchestrateNexus::title().0
            );
            return None;
        }
        Some(((), call.query))
    }

    /// An answer, or the Matrix's refusal to write, which changed nothing.
    fn answer(
        &self,
        _grant: (),
        input: orchestrate::Input,
        _configuration: Arc<Transport>,
    ) -> Reply<public_call::Output, Infallible, Infallible> {
        Reply::Once(match self.orchestrate.operate(&input) {
            Ok(output) => public_call::Output::Answered(output),
            Err(error) => public_call::Output::Failed(error.to_string()),
        })
    }

    fn carried(&self, _grant: &(), _closing: &Arc<SubscriptionClosing>) -> bool {
        true
    }

    fn answered(output: public_call::Output) -> public_call::Output {
        output
    }

    fn subscribed(frame: signal::Frame<Infallible, Infallible>) -> public_call::Output {
        match frame {
            signal::Frame::Opened(never) | signal::Frame::Lagged(never) => match never {},
            signal::Frame::Changed(never) => match never {},
        }
    }
}

/// The public socket's publication: bound and handed to the public accept
/// loop once, the first time the Matrix is found holding a text budget.
pub struct Publication {
    listeners: Arc<Listeners<OrchestrateNexus>>,
    published: Mutex<bool>,
}

/// What the publication does.
pub trait Publishing {
    /// Binds and publishes the public socket unless it already is.
    fn publish(&self) -> std::io::Result<()>;

    /// Publishes the public socket if the answer leaves a text budget held.
    fn publish_when_held(&self, answer: &meta::Output) -> std::io::Result<()>;
}

impl Publishing for Publication {
    fn publish(&self) -> std::io::Result<()> {
        let mut published = self
            .published
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !*published {
            self.listeners
                .publish_public(self.listeners.stage_public()?);
            *published = true;
        }
        Ok(())
    }

    fn publish_when_held(&self, answer: &meta::Output) -> std::io::Result<()> {
        match answer {
            meta::Output::Seeded(_)
            | meta::Output::Kept(_)
            | meta::Output::Configured(_)
            | meta::Output::Current(_) => self.publish(),
            meta::Output::ConfigureRefused(_)
            | meta::Output::SeedRefused(_)
            | meta::Output::Unset => Ok(()),
        }
    }
}

/// The meta socket's body: each meta exchange answered once, by the same
/// owner, the public socket published before an answer that first leaves a
/// text budget held is sent.
pub struct MetaDispatcher {
    orchestrate: Arc<Orchestrate>,
    publication: Arc<Publication>,
}

impl MetaAnswering for MetaDispatcher {
    type Component = OrchestrateNexus;
    type Query = meta_call::Input;
    type Response = meta_call::Output;
    type State = Infallible;
    type Change = Infallible;

    fn answer(&self, query: meta_call::Input) -> Reply<meta_call::Output, Infallible, Infallible> {
        let meta_call::Input::Call(call) = query;
        Reply::Once(match self.orchestrate.operate(&call.query) {
            Ok(output) => match self.publication.publish_when_held(&output) {
                Ok(()) => meta_call::Output::Answered(output),
                Err(error) => {
                    eprintln!(
                        "{} public socket not published: {error}",
                        OrchestrateNexus::title().0
                    );
                    meta_call::Output::Failed(format!("public socket not published: {error}"))
                }
            },
            Err(error) => meta_call::Output::Failed(error.to_string()),
        })
    }

    fn subscribed(frame: signal::Frame<Infallible, Infallible>) -> meta_call::Output {
        match frame {
            signal::Frame::Opened(never) | signal::Frame::Lagged(never) => match never {},
            signal::Frame::Changed(never) => match never {},
        }
    }
}

/// A Nexus bootstrap, run.
pub trait Running {
    /// Starts the Nexus the bootstrap names and serves it until a listener
    /// fails for good: the Matrix is opened first, at the place's state
    /// directory, then the meta socket is bound, and the public socket is
    /// published at once if the Matrix holds a text budget, or else by the
    /// first meta answer that leaves one held; the meta socket is accepted on
    /// a thread of its own, the public socket on this one once published, and
    /// every connection served on the runtime.
    fn run(self) -> Result<(), Box<dyn std::error::Error>>;
}

impl Running for NexusBootstrap {
    fn run(self) -> Result<(), Box<dyn std::error::Error>> {
        let admission = ValidAdmission::try_from(&self.admission)
            .map_err(|message| format!("invalid bootstrap admission: {message}"))?;
        let matrix: PathBuf = translator::placement::state_path(&self.place)
            .join(OrchestrateNexus::memory_file().0);
        let orchestrate = Arc::new(
            Orchestrate::open(&matrix)
                .map_err(|error| format!("Orchestrate's Matrix did not open: {error}"))?,
        );
        let listeners = Arc::new(Listeners::<OrchestrateNexus>::bind(
            &self.place,
            admission,
            self.peer_identity,
        )?);
        let publication = Arc::new(Publication {
            listeners: Arc::clone(&listeners),
            published: Mutex::new(false),
        });
        let held = orchestrate
            .operate(&meta::Input::Read)
            .map_err(|error| format!("Orchestrate's Matrix was not read: {error}"))?;
        publication.publish_when_held(&held)?;

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;

        let meta = Arc::clone(&listeners);
        let meta_answering = Arc::new(MetaDispatcher {
            orchestrate: Arc::clone(&orchestrate),
            publication,
        });
        let meta_runtime = runtime.handle().clone();
        std::thread::spawn(move || loop {
            match meta.accept_meta() {
                Ok(stream) => {
                    meta_runtime.spawn(MetaConnection::serve(
                        stream,
                        Arc::clone(&meta_answering),
                        meta.admission(),
                    ));
                }
                Err(error) => {
                    eprintln!(
                        "{} meta listener failed permanently: {error}",
                        OrchestrateNexus::title().0
                    );
                    std::process::exit(1);
                }
            }
        });

        let dispatcher = Dispatcher {
            orchestrate,
            transport: Arc::new(Transport::from(admission)),
        };
        loop {
            let accepted = listeners.accept_public(&Admitting).map_err(|error| {
                format!(
                    "{} public listener failed permanently: {error}",
                    OrchestrateNexus::title().0
                )
            })?;
            runtime.spawn(PublicConnection::serve(
                accepted.stream,
                accepted.authority,
                dispatcher.clone(),
                Arc::clone(&dispatcher.transport),
            ));
        }
    }
}
