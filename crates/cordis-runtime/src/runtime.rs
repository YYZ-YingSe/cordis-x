use crate::{
    BoxFuture, Context, Error, Result, View,
    effects::{Effect, EffectSnapshot},
    gate::{Gate, Lease},
    protected,
};
use cordis_contract::ContractId;
use cordis_kernel::{
    Action, Activation, BindingView, Event, FiberId, FiberSpec, Kernel, Lifecycle, Outcome,
    Snapshot,
};
use std::{
    any::Any,
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tokio::{runtime::Handle, sync::watch};

static NEXT_RUNTIME: AtomicU64 = AtomicU64::new(1);
type Start = dyn Fn(Context) -> BoxFuture<'static, Result<()>> + Send + Sync;

mod ownership;
mod realms;
pub use ownership::OwnershipChange;
pub use realms::{RealmChange, RealmReport};

#[derive(Clone)]
pub struct Plugin {
    pub(crate) name: String,
    pub(crate) requires: BTreeSet<ContractId>,
    pub(crate) provides: BTreeSet<ContractId>,
    start: Arc<Start>,
}

impl Plugin {
    pub fn new<F, Fut>(name: impl Into<String>, start: F) -> Self
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        Self {
            name: name.into(),
            requires: BTreeSet::new(),
            provides: BTreeSet::new(),
            start: Arc::new(move |ctx| Box::pin(start(ctx))),
        }
    }

    pub fn requires<T: ?Sized>(mut self, service: &crate::Service<T>) -> Self {
        self.requires.insert(service.contract().clone());
        self
    }

    pub fn provides<T: ?Sized>(mut self, service: &crate::Service<T>) -> Self {
        self.provides.insert(service.contract().clone());
        self
    }
}

struct Installed {
    plugin: Plugin,
    origin: View,
    view: View,
    inheritance: Option<Inheritance>,
}

struct Inheritance {
    view: View,
    contracts: BTreeSet<ContractId>,
}

pub(crate) struct Binding {
    pub descriptor: Option<cordis_contract::Descriptor>,
    pub value: Arc<dyn Any + Send + Sync>,
    pub definition: Weak<ActivationData>,
    pub gate: Arc<Gate>,
}

pub(crate) struct ActivationData {
    pub activation: Activation,
    pub gate: Arc<Gate>,
    pub view: View,
    pub bindings: BTreeMap<ContractId, Arc<Binding>>,
    pub provision_view: View,
    pub effects: Mutex<BTreeMap<u64, Arc<Effect>>>,
    pub next_effect: AtomicU64,
    pins: Mutex<Vec<Lease>>,
}

pub(crate) struct Authority {
    alive: AtomicBool,
    pub strict: bool,
}
impl Authority {
    pub fn new(strict: bool) -> Arc<Self> {
        Arc::new(Self {
            alive: AtomicBool::new(true),
            strict,
        })
    }
    pub fn valid(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }
    pub fn expire(&self) {
        self.alive.store(false, Ordering::Release);
    }
}

pub(crate) struct State {
    pub kernel: Kernel,
    installed: BTreeMap<FiberId, Installed>,
    observations: BTreeMap<FiberId, Arc<Mutex<Option<Snapshot>>>>,
    pub activations: BTreeMap<Activation, Arc<ActivationData>>,
    pub services: BTreeMap<(Activation, ContractId), Arc<Binding>>,
    realms: crate::view::RealmDomain,
    pub stopping: bool,
}

pub(crate) struct Inner {
    pub state: Mutex<State>,
    pub executor: Handle,
    pub changed: watch::Sender<u64>,
    instances_changed: watch::Sender<u64>,
    pub events: Mutex<crate::events::Registry>,
    pub retained: Mutex<Vec<Weak<crate::retention::Pin>>>,
    pub references: Mutex<crate::reference::Registry>,
    diagnostics: Mutex<VecDeque<Error>>,
}

#[derive(Clone)]
pub struct Runtime {
    pub(crate) inner: Arc<Inner>,
}

impl Default for Runtime {
    fn default() -> Self {
        Self::new()
    }
}

impl Runtime {
    /// Construct inside a Tokio runtime. Always await `shutdown()` before stopping the executor.
    pub fn new() -> Self {
        let (changed, _) = watch::channel(0);
        Self {
            inner: Arc::new(Inner {
                executor: Handle::current(),
                changed,
                instances_changed: watch::channel(0).0,
                events: Mutex::default(),
                retained: Mutex::default(),
                references: Mutex::default(),
                diagnostics: Mutex::default(),
                state: Mutex::new(State {
                    kernel: Kernel::new(NEXT_RUNTIME.fetch_add(1, Ordering::Relaxed)),
                    installed: BTreeMap::new(),
                    observations: BTreeMap::new(),
                    activations: BTreeMap::new(),
                    services: BTreeMap::new(),
                    realms: crate::view::RealmDomain::default(),
                    stopping: false,
                }),
            }),
        }
    }

    pub fn install(&self, plugin: Plugin) -> Result<PluginHandle> {
        self.install_in(View::new(), plugin)
    }

    pub fn install_in(&self, view: View, plugin: Plugin) -> Result<PluginHandle> {
        self.inner.install(view, plugin, None, None)
    }

    pub fn snapshots(&self) -> Vec<Snapshot> {
        self.inner.state.lock().unwrap().kernel.snapshots()
    }

    /// Subscribe before reading snapshots to avoid missing a concurrent change.
    /// Values are wake-up counters, not a lossless event log or configuration revisions.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.inner.changed.subscribe()
    }

    /// Wake when instance snapshots may have changed, including ownership,
    /// replacement and retirement. Effect-only completions do not change
    /// these snapshots. Use `subscribe` when observing effect status as well.
    /// Subscribe before reading snapshots. Multiple changes can coalesce.
    pub fn subscribe_instances(&self) -> watch::Receiver<u64> {
        self.inner.instances_changed.subscribe()
    }

    /// Validate a proposed replacement against all current declarations, including
    /// plugins installed outside the loader. This executes no plugin callbacks and
    /// reserves nothing; ordinary installation checks still run when applying it.
    pub fn validate_replacement(
        &self,
        retiring: &[PluginHandle],
        additions: &[(View, Plugin)],
    ) -> Result<()> {
        self.validate_reconfiguration(retiring, additions, &[], &[])
            .map(|_| ())
    }

    /// Most recent 256 asynchronous dispatch failures, including dispatches whose wait was dropped.
    pub fn diagnostics(&self) -> Vec<Error> {
        self.inner
            .diagnostics
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect()
    }

    pub async fn shutdown(&self) -> Result<()> {
        let mut changed = self.inner.changed.subscribe();
        {
            let mut state = self.inner.state.lock().unwrap();
            state.stopping = true;
            let ids: Vec<_> = state.kernel.snapshots().into_iter().map(|s| s.id).collect();
            for id in ids {
                if state.kernel.snapshot(id).is_err() {
                    continue;
                }
                let actions = state.kernel.step(Event::Retire(id))?;
                self.inner.execute_locked(&mut state, actions);
            }
        }
        self.inner.notify();
        loop {
            let snapshots = self.snapshots();
            let failures: Vec<_> = snapshots
                .iter()
                .filter_map(|s| match &s.outcome {
                    Some(Outcome::CleanupFailed(message)) => {
                        Some(Error::CleanupFailed(s.id, message.clone()))
                    }
                    _ => None,
                })
                .collect();
            if !failures.is_empty() {
                return Err(Error::Aggregate(failures));
            }
            if snapshots.iter().all(|s| s.state == Lifecycle::Inactive) {
                return Ok(());
            }
            changed.changed().await.map_err(|_| Error::RuntimeStopped)?;
        }
    }
}

impl Inner {
    pub fn record(&self, error: Error) {
        let mut diagnostics = self.diagnostics.lock().unwrap();
        if diagnostics.len() == 256 {
            diagnostics.pop_front();
        }
        diagnostics.push_back(error);
    }
    pub fn notify(&self) {
        self.instances_changed
            .send_modify(|revision| *revision += 1);
        self.notify_observers();
    }

    pub(crate) fn notify_observers(&self) {
        self.changed.send_modify(|revision| *revision += 1);
    }

    pub fn install(
        self: &Arc<Self>,
        view: View,
        plugin: Plugin,
        parent: Option<Activation>,
        waiter: Option<Activation>,
    ) -> Result<PluginHandle> {
        let mut state = self.state.lock().unwrap();
        if state.stopping {
            return Err(Error::RuntimeStopped);
        }
        let view = view.localize(&state.realms);
        let mut requires: BTreeSet<_> = plugin.requires.iter().map(|c| view.slot(c)).collect();
        let mut inheritance = None;
        if let Some(definition) = waiter {
            let source = state.activations.get(&definition).ok_or(Error::Closed)?;
            if source.gate.phase() == crate::gate::Phase::Closed {
                return Err(Error::Closed);
            }
            // Project the installing definition's committed view into this child.
            // Each hop filters by realm; an explicit declaration shadows inheritance.
            // Making these real graph edges retains providers even when the child
            // is owned by the caller of a service rather than by its definition.
            for contract in source.bindings.keys() {
                let slot = source.view.slot(contract);
                if !plugin.requires.contains(contract) && view.slot(contract) == slot {
                    requires.insert(slot);
                }
            }
            inheritance = Some(Inheritance {
                view: source.view.clone(),
                contracts: source.bindings.keys().cloned().collect(),
            });
        }
        let spec = FiberSpec {
            name: plugin.name.clone(),
            parent,
            requires,
            provides: plugin.provides.iter().map(|c| view.slot(c)).collect(),
        };
        let (id, actions) = state.kernel.install(spec)?;
        let observation = Arc::new(Mutex::new(None));
        state.observations.insert(id, observation.clone());
        let mut values = (*state.realms.snapshot()).clone();
        values.insert(id, view.realm_map());
        state.realms.publish(values);
        let managed = view.clone().managed(state.realms.clone(), id);
        state.installed.insert(
            id,
            Installed {
                plugin,
                origin: view,
                view: managed,
                inheritance,
            },
        );
        self.execute_locked(&mut state, actions);
        drop(state);
        self.notify();
        Ok(PluginHandle {
            id,
            inner: self.clone(),
            observation,
            waiter,
        })
    }

    pub fn event(self: &Arc<Self>, event: Event) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let actions = state.kernel.step(event)?;
        self.execute_locked(&mut state, actions);
        drop(state);
        self.notify();
        Ok(())
    }

    // Only bookkeeping and spawn happen under the state lock; spawn never polls synchronously.
    fn execute_locked(self: &Arc<Self>, state: &mut State, actions: Vec<Action>) {
        for action in actions {
            match action {
                Action::Start {
                    activation,
                    bindings,
                } => self.start_locked(state, activation, bindings),
                Action::Publish(a) => state.activations[&a].gate.activate(),
                Action::Withdraw(a) => {
                    let data = state.activations[&a].clone();
                    data.gate.close();
                    let inner = self.clone();
                    self.executor.spawn(async move {
                        data.gate.drained().await;
                        inner
                            .event(Event::Drained(a))
                            .expect("drain event for live activation");
                    });
                }
                Action::Recover(a) => {
                    let data = state.activations[&a].clone();
                    data.gate.recover();
                    let inner = self.clone();
                    self.executor.spawn(async move {
                        let result = loop {
                            let effect = data
                                .effects
                                .lock()
                                .unwrap()
                                .last_key_value()
                                .map(|(_, effect)| effect.clone());
                            let Some(effect) = effect else {
                                break Ok(());
                            };
                            if let Err(error) = effect.run().await {
                                break Err(error.to_string());
                            }
                            data.gate.drained().await;
                            let released =
                                data.effects.lock().unwrap().remove(&effect.snapshot().id);
                            drop(released);
                        };
                        inner
                            .event(Event::Recovered {
                                activation: a,
                                result,
                            })
                            .expect("recovery event for live activation");
                    });
                }
                Action::Release(a) => {
                    let data = state.activations.remove(&a).unwrap();
                    data.gate.finish();
                    // Drop resources and dependency pins only after all inverses have completed.
                    let keys: Vec<_> = state
                        .services
                        .keys()
                        .filter(|(activation, _)| *activation == a)
                        .cloned()
                        .collect();
                    let removed: Vec<_> = keys
                        .into_iter()
                        .filter_map(|key| state.services.remove(&key))
                        .collect();
                    data.pins.lock().unwrap().clear();
                    // Service destructors are user code too; never execute them under the coordinator lock.
                    self.executor.spawn(async move {
                        drop(removed);
                        drop(data);
                    });
                }
            }
        }
        let terminal = state.kernel.collect_retired();
        if !terminal.is_empty() {
            let mut views = (*state.realms.snapshot()).clone();
            let mut retired = Vec::new();
            for snapshot in terminal {
                let id = snapshot.id;
                if let Some(observation) = state.observations.remove(&id) {
                    *observation.lock().unwrap() = Some(snapshot);
                }
                views.remove(&id);
                if let Some(installed) = state.installed.remove(&id) {
                    retired.push(installed);
                }
            }
            state.realms.publish(views);
            self.executor.spawn(async move {
                drop(retired);
            });
        }
    }

    fn start_locked(
        self: &Arc<Self>,
        state: &mut State,
        activation: Activation,
        bindings: BindingView,
    ) {
        let mut resolved = BTreeMap::new();
        let mut pins = Vec::new();
        for (slot, provider) in bindings {
            let binding = state.services[&(provider, slot.contract.clone())].clone();
            pins.push(
                binding
                    .gate
                    .enter(false, false)
                    .expect("committed provider is active"),
            );
            resolved.insert(slot.contract, binding);
        }
        let installed = &state.installed[&activation.fiber];
        let callback = installed.plugin.start.clone();
        let data = Arc::new(ActivationData {
            activation,
            gate: Gate::new(),
            view: installed.view.clone(),
            provision_view: View::new().with_realms(installed.view.realm_map()),
            bindings: resolved,
            effects: Mutex::new(BTreeMap::new()),
            next_effect: AtomicU64::new(1),
            pins: Mutex::new(pins),
        });
        let setup_lease = data.gate.enter(true, false).unwrap();
        let authority = Authority::new(false);
        let context = Context::base(self, data.clone(), Some(authority.clone()));
        state.activations.insert(activation, data);
        let inner = self.clone();
        self.executor.spawn(async move {
            let result = protected(async move { callback(context).await })
                .await
                .map_err(|e| e.to_string());
            authority.expire();
            drop(setup_lease);
            inner
                .event(Event::Initialized { activation, result })
                .expect("initializer completion for live activation");
        });
    }
}

#[derive(Clone)]
pub struct PluginHandle {
    pub(crate) id: FiberId,
    pub(crate) inner: Arc<Inner>,
    pub(crate) waiter: Option<Activation>,
    observation: Arc<Mutex<Option<Snapshot>>>,
}

/// Adapter registries can refer to a child without retaining the Runtime.
#[derive(Clone)]
pub struct WeakPluginHandle {
    id: FiberId,
    inner: Weak<Inner>,
    waiter: Option<Activation>,
    observation: Arc<Mutex<Option<Snapshot>>>,
}
impl WeakPluginHandle {
    /// Successful retirement has no remaining code, children or cleanup work.
    pub fn is_retired(&self) -> bool {
        self.observation.lock().unwrap().is_some()
    }
    pub fn upgrade(&self) -> Option<PluginHandle> {
        Some(PluginHandle {
            id: self.id,
            inner: self.inner.upgrade()?,
            waiter: self.waiter,
            observation: self.observation.clone(),
        })
    }
}

impl PluginHandle {
    pub fn downgrade(&self) -> WeakPluginHandle {
        WeakPluginHandle {
            id: self.id,
            inner: Arc::downgrade(&self.inner),
            waiter: self.waiter,
            observation: self.observation.clone(),
        }
    }
    pub fn id(&self) -> FiberId {
        self.id
    }
    pub fn snapshot(&self) -> Snapshot {
        let state = self.inner.state.lock().unwrap();
        self.observation
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| state.kernel.snapshot(self.id).expect("live handle"))
    }

    pub fn effects(&self) -> Vec<EffectSnapshot> {
        let state = self.inner.state.lock().unwrap();
        let Some(a) = state
            .kernel
            .snapshot(self.id)
            .ok()
            .and_then(|s| s.activation)
        else {
            return Vec::new();
        };
        state
            .activations
            .get(&a)
            .map(|data| {
                data.effects
                    .lock()
                    .unwrap()
                    .values()
                    .map(|e| e.snapshot())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Wait for Active; missing dependencies remain pending. Dropping this wait does not stop initialization.
    pub async fn ready(&self) -> Result<Snapshot> {
        self.wait(true, false).await
    }

    /// Unlike `ready`, also returns when waiting for missing dependencies.
    pub async fn settled(&self) -> Result<Snapshot> {
        self.wait(false, false).await
    }

    pub async fn dispose(&self) -> Result<()> {
        {
            let mut state = self.inner.state.lock().unwrap();
            if self.observation.lock().unwrap().is_none() {
                let actions = state.kernel.step(Event::Retire(self.id))?;
                self.inner.execute_locked(&mut state, actions);
            }
        }
        self.inner.notify();
        self.wait(false, true).await.map(|_| ())
    }

    pub async fn restart(&self) -> Result<Snapshot> {
        if self.observation.lock().unwrap().is_some() {
            return Err(Error::Retired(self.id));
        }
        self.inner.event(Event::Restart(self.id))?;
        self.settled().await
    }

    async fn wait(&self, active: bool, disposal: bool) -> Result<Snapshot> {
        let mut changed = self.inner.changed.subscribe();
        loop {
            let snapshot = {
                let state = self.inner.state.lock().unwrap();
                if active
                    && let Some(waiter) = self.waiter
                    && let Ok(waiting) = state.kernel.snapshot(waiter.fiber)
                    && waiting.activation == Some(waiter)
                    && waiting.state == Lifecycle::Loading
                    && state.kernel.depends_on(self.id, waiter.fiber)
                {
                    return Err(Error::WouldDeadlock);
                }
                let snapshot = self
                    .observation
                    .lock()
                    .unwrap()
                    .clone()
                    .map(Ok)
                    .unwrap_or_else(|| state.kernel.snapshot(self.id))?;
                if let Some(Outcome::CleanupFailed(message)) = &snapshot.outcome {
                    return Err(Error::CleanupFailed(self.id, message.clone()));
                }
                // Report a failed dependent instead of hanging forever behind its cleanup lease.
                if snapshot.state == Lifecycle::Unloading {
                    let retained = self.inner.retained.lock().unwrap();
                    let mut failures = retained
                        .iter()
                        .filter_map(Weak::upgrade)
                        .filter_map(|pin| {
                            if !pin.live() {
                                return None;
                            }
                            let error = pin.failure.lock().unwrap().clone()?;
                            Some((pin.provider.fiber, pin.owner.fiber, error.to_string()))
                        })
                        .chain(
                            state
                                .kernel
                                .cleanup_failures()
                                .map(|(id, message)| (id, id, message.to_owned())),
                        )
                        .peekable();
                    if failures.peek().is_some() {
                        let reachable = retention_waits(&state, &retained, self.id);
                        if let Some((_, id, message)) =
                            failures.find(|(blocker, _, _)| reachable.contains(blocker))
                        {
                            return Err(Error::CleanupBlocked(id, message));
                        }
                    }
                }
                snapshot
            };
            if snapshot.state == Lifecycle::Inactive {
                if disposal {
                    return Ok(snapshot);
                }
                if let Some(Outcome::InitializationFailed(message)) = &snapshot.outcome {
                    return Err(Error::InitializationFailed(self.id, message.clone()));
                }
                if let Some(Outcome::ExecutionFailed(message)) = &snapshot.outcome {
                    return Err(Error::ExecutionFailed(self.id, message.clone()));
                }
                if snapshot.retired {
                    return Err(Error::Retired(self.id));
                }
                if !active {
                    return Ok(snapshot);
                }
            } else if snapshot.state == Lifecycle::Active && !disposal {
                return Ok(snapshot);
            }
            changed.changed().await.map_err(|_| Error::RuntimeStopped)?;
        }
    }
}

// Dynamic retention contributes drain barriers, never discovery/required edges.
pub(crate) fn retention_waits(
    state: &State,
    pins: &[Weak<crate::retention::Pin>],
    start: FiberId,
) -> BTreeSet<FiberId> {
    state.kernel.recovery_blockers(
        start,
        pins.iter()
            .filter_map(Weak::upgrade)
            .filter(|pin| pin.live())
            .map(|pin| (pin.provider.fiber, pin.owner.fiber)),
    )
}
