use super::*;
use cordis_sdk_core::{
    Context, LocalFuture,
    backend::{Callback, Producer},
};
use futures_util::{FutureExt, future::Shared};
use tokio::sync::{Notify, watch};

pub struct Frame {
    pub open: Cell<bool>,
    pub pending: Cell<usize>,
    pub closed: tokio::sync::watch::Sender<bool>,
    pub changed: Notify,
    pub cancellation: Option<watch::Receiver<bool>>,
}
impl Frame {
    pub fn new(cancellation: Option<watch::Receiver<bool>>) -> Rc<Self> {
        Rc::new(Self {
            open: Cell::new(true),
            pending: Cell::new(0),
            closed: tokio::sync::watch::channel(false).0,
            changed: Notify::new(),
            cancellation,
        })
    }
    pub async fn finish(&self) {
        self.open.set(false);
        // Stop observations before draining operations that retain real responsibility.
        self.closed.send_replace(true);
        while self.pending.get() > 0 {
            self.changed.notified().await;
        }
    }
}
pub type WireCallback = Rc<dyn Fn(Context, Payload) -> LocalFuture<Payload>>;
pub fn control_callback(callback: Callback) -> WireCallback {
    Rc::new(move |ctx, payload| {
        let callback = callback.clone();
        Box::pin(async move {
            callback(ctx, payload.control_only().map_err(unknown)?)
                .await
                .map(Into::into)
        })
    })
}
pub struct Entry {
    pub callback: RefCell<Option<WireCallback>>,
    result: RefCell<Option<Shared<LocalFuture<Payload>>>>,
    pub cancellation: watch::Sender<bool>,
    pub running: Cell<usize>,
}
impl Entry {
    fn new(callback: WireCallback) -> Self {
        Self {
            callback: RefCell::new(Some(callback)),
            result: RefCell::default(),
            cancellation: watch::channel(false).0,
            running: Cell::new(0),
        }
    }
    pub async fn call(
        self: Rc<Self>,
        ctx: Context,
        args: Value,
        once: bool,
        release: bool,
    ) -> Result<Value> {
        self.call_payload(ctx, args.into(), once, release)
            .await?
            .control_only()
            .map_err(unknown)
    }
    pub async fn call_payload(
        self: Rc<Self>,
        ctx: Context,
        args: Payload,
        once: bool,
        release: bool,
    ) -> Result<Payload> {
        let cached = if once {
            self.result.borrow().clone()
        } else {
            None
        };
        let future = if let Some(future) = cached {
            future
        } else {
            let callback = self
                .callback
                .borrow()
                .clone()
                .ok_or_else(|| refused("closed", "callback retired"))?;
            let entry = self.clone();
            let future: LocalFuture<Payload> = Box::pin(async move {
                entry.running.set(entry.running.get() + 1);
                let result = std::panic::AssertUnwindSafe(async { callback(ctx, args).await })
                    .catch_unwind()
                    .await
                    .unwrap_or_else(|_| Err(unknown("callback panicked")));
                entry.running.set(entry.running.get() - 1);
                if release && result.is_ok() {
                    let removed = entry.callback.borrow_mut().take();
                    drop(removed);
                }
                result
            });
            let shared = future.shared();
            if once {
                *self.result.borrow_mut() = Some(shared.clone());
            }
            shared
        };
        future.await
    }
}
pub struct Sequence {
    producer: RefCell<Option<Producer>>,
    next: Cell<u64>,
    running: Cell<bool>,
    ended: Cell<bool>,
    steps: RefCell<BTreeMap<String, Rc<Entry>>>,
}
pub struct Registry {
    pub interfaces: cordis_sdk_core::reference::Bindings,
    entry_sweep: cordis_wire::retention::Sweep,
    sequence_sweep: cordis_wire::retention::Sweep,
    next: Cell<u64>,
    pub entries: RefCell<BTreeMap<String, Rc<Entry>>>,
    sequences: RefCell<BTreeMap<String, Rc<Sequence>>>,
    event_calls: cordis_wire::operations::Incoming,
    middleware_calls: cordis_wire::operations::Incoming,
}
impl Default for Registry {
    fn default() -> Self {
        Self {
            interfaces: Default::default(),
            entry_sweep: Default::default(),
            sequence_sweep: Default::default(),
            next: Cell::new(0),
            entries: RefCell::default(),
            sequences: RefCell::default(),
            event_calls: cordis_wire::operations::Incoming::new(
                cordis_wire::operations::RESERVED_CAPACITY,
            ),
            middleware_calls: cordis_wire::operations::Incoming::new(
                2 * cordis_wire::operations::RESERVED_CAPACITY,
            ),
        }
    }
}
impl Registry {
    pub fn configure(&self, capacity: usize) -> Result<()> {
        self.event_calls.grow(capacity).map_err(unknown)?;
        self.middleware_calls.grow(2 * capacity).map_err(unknown)
    }
    pub fn id(&self, prefix: char) -> Result<String> {
        self.next.set(
            self.next
                .get()
                .checked_add(1)
                .ok_or_else(|| refused("exhausted", "callback identity exhausted"))?,
        );
        Ok(format!("{prefix}{}", self.next.get()))
    }
    pub fn insert(&self, prefix: char, callback: Callback) -> Result<String> {
        self.insert_payload(prefix, control_callback(callback))
    }
    pub fn insert_payload(&self, prefix: char, callback: WireCallback) -> Result<String> {
        if self.entry_sweep.due(self.entries.borrow().len()) {
            self.entries
                .borrow_mut()
                .retain(|_, e| e.callback.borrow().is_some() || e.running.get() != 0);
            self.entry_sweep.retained(self.entries.borrow().len());
        }
        let id = self.id(prefix)?;
        self.entries
            .borrow_mut()
            .insert(id.clone(), Rc::new(Entry::new(callback)));
        Ok(id)
    }
    pub fn remove(&self, id: &str) {
        let removed = self.entries.borrow_mut().remove(id);
        drop(removed);
    }
    pub fn get(&self, id: &str) -> Result<Rc<Entry>> {
        self.entries
            .borrow()
            .get(id)
            .cloned()
            .ok_or_else(|| refused("closed", "callback absent"))
    }
    pub fn release(&self, id: &str) -> Result<()> {
        let entry = self.get(id)?;
        if entry.running.get() > 0 {
            return Err(refused("busy", "callback still running"));
        }
        let removed = entry.callback.borrow_mut().take();
        drop(removed);
        Ok(())
    }
    pub fn admit(&self, call: &str) -> Result<cordis_wire::operations::Admission> {
        let (prefix, value) = call
            .split_at_checked(1)
            .ok_or_else(|| refused("invalid_argument", "callback identity"))?;
        let id = cordis_wire::operations::Id::parse(value)
            .ok_or_else(|| refused("invalid_argument", "callback identity"))?;
        let inbox = match prefix {
            "v" => &self.event_calls,
            "w" => &self.middleware_calls,
            _ => return Err(refused("invalid_argument", "callback identity")),
        };
        inbox
            .admit(id)
            .ok_or_else(|| refused("duplicate_operation", call))
    }
    pub fn sequence(&self, producer: Producer) -> Result<String> {
        if self.sequence_sweep.due(self.sequences.borrow().len()) {
            self.sequences
                .borrow_mut()
                .retain(|_, e| e.producer.borrow().is_some() || e.running.get());
            self.sequence_sweep.retained(self.sequences.borrow().len());
        }
        let id = self.id('s')?;
        self.sequences.borrow_mut().insert(
            id.clone(),
            Rc::new(Sequence {
                producer: RefCell::new(Some(producer)),
                next: Cell::new(1),
                running: Cell::new(false),
                ended: Cell::new(false),
                steps: RefCell::default(),
            }),
        );
        Ok(id)
    }
    pub fn remove_sequence(&self, id: &str) {
        let removed = self.sequences.borrow_mut().remove(id);
        drop(removed);
    }
    pub async fn sequence_call(
        &self,
        command: &str,
        id: &str,
        step: &str,
        ctx: Context,
    ) -> Result<Value> {
        let sequence = self
            .sequences
            .borrow()
            .get(id)
            .cloned()
            .ok_or_else(|| refused("closed", "sequence absent"))?;
        if command == "sequence_release" {
            if sequence.running.get()
                || sequence
                    .steps
                    .borrow()
                    .values()
                    .any(|s| s.callback.borrow().is_some())
            {
                return Err(refused("owned", "sequence inverses remain"));
            }
            let removed = sequence.producer.borrow_mut().take();
            drop(removed);
            sequence.ended.set(true);
            return Ok(Value::Null);
        }
        if command == "sequence_undo" {
            let entry = sequence
                .steps
                .borrow()
                .get(step)
                .cloned()
                .ok_or_else(|| refused("closed", "inverse absent"))?;
            return entry.call(ctx, Value::Null, true, true).await;
        }
        if sequence.running.get() || sequence.ended.get() || step != sequence.next.get().to_string()
        {
            return Err(refused("invalid_step", "sequence order or state mismatch"));
        }
        let producer = sequence
            .producer
            .borrow()
            .clone()
            .ok_or_else(|| refused("closed", "producer absent"))?;
        sequence.next.set(
            sequence
                .next
                .get()
                .checked_add(1)
                .ok_or_else(|| refused("exhausted", "step identity exhausted"))?,
        );
        sequence.running.set(true);
        let result = std::panic::AssertUnwindSafe(async { producer(ctx).await })
            .catch_unwind()
            .await
            .unwrap_or_else(|_| Err(unknown("producer panicked")));
        sequence.running.set(false);
        let (inverse, complete, failure) = match result {
            Ok(step) => step.into_parts(),
            Err(Failure::Rejected(e) | Failure::Refused(e)) => {
                sequence.ended.set(true);
                return Ok(
                    json!({"done":true,"inverse":null,"error":{"code":e.code,"message":e.message}}),
                );
            }
            Err(e) => {
                sequence.ended.set(true);
                return Err(e);
            }
        };
        let label = inverse.as_ref().map(|_| "Rust step inverse");
        if let Some(inverse) = inverse {
            sequence
                .steps
                .borrow_mut()
                .insert(step.into(), Rc::new(Entry::new(control_callback(inverse))));
        }
        let complete = complete || failure.is_some();
        sequence.ended.set(complete);
        Ok(
            json!({"done":complete,"inverse":label,"error":failure.map(|message|json!({"code":"step_failed","message":message}))}),
        )
    }
    pub fn recovered(&self) -> bool {
        self.entries
            .borrow()
            .values()
            .all(|e| e.callback.borrow().is_none() && e.running.get() == 0)
            && self
                .sequences
                .borrow()
                .values()
                .all(|e| e.producer.borrow().is_none() && !e.running.get())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cordis_sdk_core::{
        LocalFuture,
        backend::{Backend, Operation, Reply},
    };
    struct Unused;
    impl Backend for Unused {
        fn observe(
            &self,
            _: cordis_sdk_core::backend::Observation,
        ) -> cordis_sdk_core::FutureResult {
            Box::pin(async {
                Err(cordis_sdk_core::refused(
                    "unsupported_observation",
                    "this fixture implements no observations",
                ))
            })
        }

        fn submit(&self, _: Operation) -> LocalFuture<Reply> {
            Box::pin(async { Err(refused("unused", "no host calls expected")) })
        }
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }
    #[tokio::test]
    async fn failed_cleanup_is_cached_and_keeps_its_capture() {
        let attempts = Rc::new(Cell::new(0));
        let counter = attempts.clone();
        let entry = Rc::new(Entry::new(Rc::new(move |_, _| {
            counter.set(counter.get() + 1);
            Box::pin(async { Err(refused("failed", "cleanup obligation remains")) })
        })));
        let ctx = Context::from_backend(Rc::new(Unused));
        assert!(
            entry
                .clone()
                .call(ctx.clone(), Value::Null, true, true)
                .await
                .is_err()
        );
        assert!(
            entry
                .clone()
                .call(ctx, Value::Null, true, true)
                .await
                .is_err()
        );
        assert_eq!(attempts.get(), 1);
        assert!(entry.callback.borrow().is_some());
    }
}
