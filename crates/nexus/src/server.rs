//! Orchestrate's sockets, served by the serving every Nexus shares
//! (`nexus-serving`).
//!
//! The Matrix is opened first, then both sockets are bound. The public one is
//! Orchestrate's direct binary endpoint: each exchange is answered once, from
//! the one owner, `Orchestrate`, which takes one signal at a time under its
//! own lock. The meta one answers that no setting is set, Orchestrate having
//! none: the serving asks every Nexus for a meta lane. Neither contract has a
//! subscription, so no stream frame is ever carried: the state and change of
//! both are uninhabited.

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;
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

/// The public socket admits every peer, all alike: a Nexus keeps nobody out,
/// and no answer of Orchestrate depends on who asks.
pub struct Admitting;

impl PeerAdmitting for Admitting {
    type Authority = ();

    fn translator() {}

    fn peer(&self, _caller: &translator::Caller) {}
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

/// The public socket's bodies: every exchange is a Call, operated on
/// `Orchestrate`. The Caller it carries is not read.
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
    type Authority = ();
    /// An exchange is answered the same for everyone admitted.
    type Grant = ();
    type Input = orchestrate::Input;

    fn configuration(&self) -> Option<Arc<Transport>> {
        Some(Arc::clone(&self.transport))
    }

    fn admitted(
        &self,
        _authority: &(),
        _caller: &translator::Caller,
        query: public_call::Input,
    ) -> Option<((), orchestrate::Input)> {
        let public_call::Input::Call(call) = query;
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

/// The meta socket's body: Orchestrate has no setting, and says so.
pub struct MetaDispatcher;

impl MetaAnswering for MetaDispatcher {
    type Component = OrchestrateNexus;
    type Query = meta_call::Input;
    type Response = meta_call::Output;
    type State = Infallible;
    type Change = Infallible;

    fn answer(&self, _query: meta_call::Input) -> Reply<meta_call::Output, Infallible, Infallible> {
        Reply::Once(meta_call::Output::Answered(meta::Output::Unset))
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
    /// directory, then both sockets are bound; the meta socket is accepted on
    /// a thread of its own, the public socket on this one, and every
    /// connection served on the runtime.
    fn run(self) -> Result<(), Box<dyn std::error::Error>>;
}

impl Running for NexusBootstrap {
    fn run(self) -> Result<(), Box<dyn std::error::Error>> {
        let admission = ValidAdmission::try_from(&self.admission)
            .map_err(|message| format!("invalid bootstrap admission: {message}"))?;
        let matrix: PathBuf =
            translator::placement::state_path(&self.place).join(OrchestrateNexus::memory_file().0);
        let orchestrate = Arc::new(
            Orchestrate::open(&matrix)
                .map_err(|error| format!("Orchestrate's Matrix did not open: {error}"))?,
        );
        let listeners = Arc::new(Listeners::<OrchestrateNexus>::bind(
            &self.place,
            admission,
            self.peer_identity,
        )?);
        listeners.publish_public(listeners.stage_public()?);

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;

        let meta = Arc::clone(&listeners);
        let meta_answering = Arc::new(MetaDispatcher);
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
                (),
                dispatcher.clone(),
                Arc::clone(&dispatcher.transport),
            ));
        }
    }
}
