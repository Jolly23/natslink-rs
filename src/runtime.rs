use std::future::Future;
use std::sync::OnceLock;

use tokio::runtime::Handle;
use tokio::task::JoinHandle;
use tokio_util::task::TaskTracker;

/// Optional runtime placement for the `*_with_runtime` constructors.
///
/// Each omitted handle is captured independently from the first `start()` caller.
/// Setting only `io` therefore leaves subscription handlers on the caller's runtime.
/// Construction does not require an entered runtime. Later lifecycle calls do not
/// change the selected runtimes.
///
/// Call `start()` from an entered Tokio runtime even when both handles are
/// explicit. Asynchronous lifecycle calls require Tokio's timer context.
///
/// The caller owns both runtimes and must keep them running until `stop()` completes
/// and any unawaited Sync / PerMessage handlers finish. Handles do not keep a runtime
/// alive. Enable I/O and timers on the communication runtime; a current-thread runtime
/// must be actively driven. No runtime or thread affinity is created by this crate.
#[derive(Clone, Debug, Default)]
pub struct RuntimeOptions {
    /// Runs connection setup, async-nats I/O, reconnect/rebuild supervision,
    /// subscription readers and mirrored senders. Gate, DedupKey and the
    /// connection-options tweak execute here too and must remain lightweight.
    pub io: Option<Handle>,
    /// Runs subscription Handler invocation and its returned future in every
    /// worker mode. Sync still waits for each handler before reading the next
    /// message; crossing runtimes adds one task handoff per message.
    /// Ignored by publishers. This does not move synchronous `publish` calls.
    pub callbacks: Option<Handle>,
}

/// Binding happens at Start, rather than construction or a pre-Start Resume.
/// Owners share this object with their links so later rebuilds cannot migrate.
pub(crate) struct TaskRuntime {
    configured: Option<Handle>,
    bound: OnceLock<Handle>,
}

impl TaskRuntime {
    pub(crate) fn new(configured: Option<Handle>) -> Self {
        Self {
            configured,
            bound: OnceLock::new(),
        }
    }

    pub(crate) fn bind(&self, fallback: &Handle) {
        self.bound
            .get_or_init(|| self.configured.clone().unwrap_or_else(|| fallback.clone()));
    }

    pub(crate) fn handle(&self) -> Handle {
        self.bound
            .get()
            .or(self.configured.as_ref())
            .cloned()
            .unwrap_or_else(Handle::current)
    }

    pub(crate) fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.handle().spawn(future)
    }

    pub(crate) fn spawn_tracked<F>(&self, tracker: &TaskTracker, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        tracker.spawn_on(future, &self.handle())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn construction_is_runtime_independent_and_binding_is_single_shot() {
        let default = TaskRuntime::new(None);
        let a = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let b = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // Looking up a pre-Start control operation's handle does not bind it.
        b.block_on(async { assert_eq!(default.handle().id(), b.handle().id()) });
        default.bind(a.handle());
        default.bind(b.handle());
        assert_eq!(default.handle().id(), a.handle().id());
        let explicit = TaskRuntime::new(Some(b.handle().clone()));
        explicit.bind(a.handle());
        assert_eq!(explicit.handle().id(), b.handle().id());
    }
}
