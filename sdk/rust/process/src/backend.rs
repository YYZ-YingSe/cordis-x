use super::{
    callbacks::{Frame, Registry, WireCallback, control_callback},
    channel::Channel,
    *,
};
use cordis_sdk_core::{
    LocalFuture, Next,
    backend::{Backend, Callback, Handle, Observation, Operation, Reply},
};
use futures_util::FutureExt;
use std::{any::Any, rc::Weak, time::Duration};

#[derive(Clone)]
pub struct Process {
    pub channel: Rc<Channel>,
    pub registry: Rc<Registry>,
    pub frame: Rc<Frame>,
    pub token: String,
    pub cleanup: bool,
    pub dependencies: Rc<BTreeMap<String, String>>,
    pub bindings: Rc<cordis_sdk_core::Bindings>,
}
struct Capability {
    owner: Weak<Registry>,
    key: &'static str,
    id: String,
    grant: String,
}
impl Process {
    fn resource_capability(&self) -> Result<()> {
        if self.channel.dependency_resources.get() {
            Ok(())
        } else {
            Err(refused(
                "unsupported_resource",
                "dependency resource capability not negotiated",
            ))
        }
    }
    fn capability(&self, reply: Value, key: &'static str, id: Option<&str>) -> Result<Handle> {
        let value = text(&reply, key).map_err(unknown)?;
        let grant = text(&reply, "grant").map_err(unknown)?;
        if id.is_some_and(|id| id != value)
            || grant.len() != 32
            || !grant
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(unknown("invalid capability acknowledgement"));
        }
        Ok(Handle::new(Capability {
            owner: Rc::downgrade(&self.registry),
            key,
            id: value.into(),
            grant: grant.into(),
        }))
    }
    pub fn next(&self, payload: &Value) -> Result<Next> {
        let reply = json!({"call":text(payload,"call")?,"grant":text(payload,"next")?});
        Ok(Next::from_handle(self.capability(reply, "call", None)?))
    }
    fn args(&self, handle: &Handle, key: &'static str) -> Result<Value> {
        let cap = handle
            .downcast_ref::<Capability>()
            .ok_or_else(|| refused("invalid_handle", "foreign backend"))?;
        if cap.key != key || !Weak::ptr_eq(&cap.owner, &Rc::downgrade(&self.registry)) {
            return Err(refused("invalid_handle", "foreign capability"));
        }
        let mut args = json!({"grant":cap.grant});
        args[key] = json!(cap.id);
        Ok(args)
    }
    async fn register(
        &self,
        command: &str,
        key: &'static str,
        prefix: char,
        args: Value,
        callback: Callback,
    ) -> Result<Reply> {
        self.register_payload(command, key, prefix, args, control_callback(callback))
            .await
    }
    async fn register_payload(
        &self,
        command: &str,
        key: &'static str,
        prefix: char,
        mut args: Value,
        callback: WireCallback,
    ) -> Result<Reply> {
        let id = self.registry.insert_payload(prefix, callback)?;
        args[key] = json!(id);
        args["context"] = json!(self.token);
        let result = self.channel.request(command, args).await;
        if matches!(result, Err(Failure::Rejected(_) | Failure::Refused(_))) {
            self.registry.remove(&id);
        }
        Ok(Reply::Handle(self.capability(result?, key, Some(&id))?))
    }
    async fn execute(&self, operation: Operation) -> Result<Reply> {
        let (command, mut args) = match operation {
            Operation::ReferenceExport { descriptor, object } => {
                let definition = descriptor.clone();
                let callback: WireCallback = Rc::new(move |ctx, payload| {
                    let object = object.clone();
                    let definition = definition.clone();
                    Box::pin(async move {
                        if payload.control["close"] == true {
                            object.close(ctx).await?;
                            return Ok(Value::Null.into());
                        }
                        let method = text(&payload.control, "method")?.to_owned();
                        let signature = cordis_sdk_core::contract::method(
                            &definition.interface().methods,
                            &method,
                        )
                        .map_err(unknown)?;
                        let args = cordis_sdk_core::Message::from_bytes(
                            signature.args.clone(),
                            payload.one().map_err(unknown)?,
                        )
                        .map_err(unknown)?;
                        if !object.typed_dispatch() {
                            args.validate(ctx.validation()).map_err(unknown)?;
                        }
                        let result = object.invoke(ctx, method, args).await?;
                        result.check(&signature.result).map_err(unknown)?;
                        Ok(Payload::message(result.encode(None).map_err(unknown)?))
                    })
                });
                let id = self.registry.insert_payload('i', callback)?;
                let interfaces = &self.registry.interfaces;
                let result = self.channel.request("reference_export", json!({"context":self.token,"callback":id,"interface":interfaces.select(&descriptor)})).await;
                if matches!(result, Err(Failure::Rejected(_) | Failure::Refused(_))) {
                    self.registry.remove(&id);
                }
                return result
                    .and_then(|reply| interfaces.accept(&descriptor, reply))
                    .map(Reply::Value);
            }
            Operation::ReferenceInvoke {
                key,
                digest,
                descriptor,
                method,
                args,
            } => {
                let signature =
                    cordis_sdk_core::contract::method(&descriptor.interface().methods, &method)
                        .map_err(unknown)?;
                let payload = Payload::with_message(
                    json!({"context":self.token,"reference":key,"digest":digest,"method":method}),
                    args.encode(None).map_err(unknown)?,
                );
                let value = self
                    .channel
                    .request_payload("reference_invoke", payload)
                    .await?;
                return cordis_sdk_core::Message::from_bytes(
                    signature.result.clone(),
                    value.one().map_err(unknown)?,
                )
                .map(Reply::Message)
                .map_err(unknown);
            }
            Operation::ReferenceDispose { key } => ("reference_dispose", json!({"reference":key})),
            Operation::Acquire {
                dependency,
                kind,
                args,
            } => {
                self.resource_capability()?;
                if !self.dependencies.contains_key(&dependency) {
                    return Err(refused("undeclared_dependency", dependency));
                }
                let args = args
                    .encode(None)
                    .map_err(|e| refused("invalid_argument", e))?;
                let id = self.registry.id('r')?;
                let reply = self.channel.request_payload("dependency_resource_acquire", Payload::with_message(json!({"context":self.token,"dependency":dependency,"kind":kind,"resource":id}), args)).await?.control_only().map_err(unknown)?;
                return Ok(Reply::Handle(self.capability(
                    operation_outcome(reply)?,
                    "resource",
                    Some(&id),
                )?));
            }
            Operation::ResourceInvoke {
                resource,
                method,
                args,
                result,
            } => {
                self.resource_capability()?;
                let mut payload = self.args(&resource, "resource")?;
                payload["context"] = json!(self.token);
                payload["method"] = json!(method);
                let bytes = args
                    .encode(None)
                    .map_err(|e| refused("invalid_argument", e))?;
                let command = if self.cleanup {
                    "cleanup_resource_call"
                } else {
                    "dependency_resource_call"
                };
                let value = self
                    .channel
                    .request_payload(command, Payload::with_message(payload, bytes))
                    .await?;
                operation_outcome(value.control.clone())?;
                return cordis_sdk_core::Message::from_bytes(result, value.one().map_err(unknown)?)
                    .map(Reply::Message)
                    .map_err(unknown);
            }
            Operation::ResourceDispose { resource } => {
                self.resource_capability()?;
                let mut payload = self.args(&resource, "resource")?;
                payload["context"] = json!(self.token);
                return operation_outcome(
                    self.channel
                        .request("dependency_resource_dispose", payload)
                        .await?,
                )
                .map(Reply::Value);
            }
            Operation::Invoke {
                dependency,
                method,
                args,
                result,
            } => {
                if !self.dependencies.contains_key(&dependency) {
                    return Err(refused("undeclared_dependency", dependency));
                }
                let args = args
                    .encode(None)
                    .map_err(|e| refused("invalid_argument", e))?;
                let command = if self.cleanup {
                    "cleanup_call"
                } else {
                    "dependency_call"
                };
                let value = self
                    .channel
                    .request_payload(
                        command,
                        Payload::with_message(
                            json!({"context":self.token,"dependency":dependency,"method":method}),
                            args,
                        ),
                    )
                    .await?;
                return cordis_sdk_core::Message::from_bytes(result, value.one().map_err(unknown)?)
                    .map(Reply::Message)
                    .map_err(unknown);
            }
            Operation::Defer { label, cleanup } => {
                return self
                    .register(
                        "effect_register",
                        "effect",
                        'e',
                        json!({"label":label}),
                        cleanup,
                    )
                    .await;
            }
            Operation::Dispose { effect } => {
                let cap = effect
                    .downcast_ref::<Capability>()
                    .ok_or_else(|| refused("invalid_handle", "foreign effect"))?;
                let command = match cap.key {
                    "effect" => "effect_dispose",
                    "listener" => "event_dispose",
                    "handler" => "middleware_dispose",
                    _ => return Err(refused("invalid_handle", "expected effect")),
                };
                (command, self.args(&effect, cap.key)?)
            }
            Operation::Scope { label } => {
                let id = self.registry.id('c')?;
                let result = self
                    .channel
                    .request(
                        "scope_register",
                        json!({"context":self.token,"scope":id,"label":label}),
                    )
                    .await?;
                return Ok(Reply::Handle(self.capability(
                    result,
                    "scope",
                    Some(&id),
                )?));
            }
            Operation::ScopeRun { scope, run } => {
                let mut args = self.args(&scope, "scope")?;
                let id = self.registry.insert('u', run)?;
                args["run"] = json!(id);
                let result = self.channel.request("scope_run", args).await;
                if !matches!(result, Err(Failure::Unknown(_))) {
                    self.registry.remove(&id);
                }
                return result.map(Reply::Value);
            }
            Operation::ScopeDispose { scope } => ("scope_dispose", self.args(&scope, "scope")?),
            Operation::Spawn { label, task } => {
                return self
                    .register("task_register", "task", 't', json!({"label":label}), task)
                    .await;
            }
            Operation::Effect { label, next } => {
                let id = self.registry.sequence(next)?;
                let result = self
                    .channel
                    .request(
                        "sequence_register",
                        json!({"context":self.token,"sequence":id,"label":label}),
                    )
                    .await;
                if matches!(result, Err(Failure::Rejected(_) | Failure::Refused(_))) {
                    self.registry.remove_sequence(&id);
                }
                return Ok(Reply::Handle(self.capability(
                    result?,
                    "sequence",
                    Some(&id),
                )?));
            }
            Operation::SequenceDispose { sequence } => {
                ("sequence_dispose", self.args(&sequence, "sequence")?)
            }
            Operation::On {
                event,
                handler,
                signature,
            } => {
                if !self.bindings.events.contains_key(&event) {
                    return Err(refused("undeclared_event", event));
                }
                let callback: WireCallback = Rc::new(move |ctx, payload| {
                    let handler = handler.clone();
                    let signature = signature.clone();
                    Box::pin(async move {
                        let input = cordis_sdk_core::Message::from_bytes(
                            signature.args.clone(),
                            payload.one().map_err(unknown)?,
                        )
                        .map_err(|e| refused("invalid_argument", e))?;
                        let flow = handler(ctx, input)
                            .await
                            .map_err(|e| e.check_declared(&signature.errors, "event errors"))?;
                        Ok(match flow {
                            cordis_sdk_core::typed::Flow::Continue => {
                                json!({"kind":"continue"}).into()
                            }
                            cordis_sdk_core::typed::Flow::Break(value) => {
                                value.check(&signature.result).map_err(unknown)?;
                                Payload::with_message(
                                    json!({"kind":"break"}),
                                    value.encode(None).map_err(unknown)?,
                                )
                            }
                        })
                    })
                });
                return self
                    .register_payload(
                        "event_register",
                        "listener",
                        'l',
                        json!({"event":event}),
                        callback,
                    )
                    .await;
            }
            Operation::Emit {
                event,
                args,
                serial,
                signature,
            } => {
                if !self.bindings.events.contains_key(&event) {
                    return Err(refused("undeclared_event", event));
                }
                let id = self.registry.id('d')?;
                let input = Payload::with_message(
                    json!({"context":self.token,"event":event,"mode":if serial {"serial"}else{"parallel"},"dispatch":id}),
                    args.encode(None)
                        .map_err(|e| refused("invalid_argument", e))?,
                );
                let reply = self
                    .channel
                    .request_payload("event_emit", input)
                    .await?
                    .control_only()
                    .map_err(unknown)?;
                let cap = self.capability(reply, "dispatch", Some(&id))?;
                let result = self
                    .channel
                    .observe(
                        "event_join",
                        self.args(&cap, "dispatch")?.into(),
                        std::future::pending(),
                    )
                    .await?;
                if result.control["kind"] != "success" {
                    if matches!(
                        result.control["kind"].as_str(),
                        Some("rejected" | "refused" | "unknown")
                    ) {
                        return operation_outcome(json!({"status":result.control["kind"],"error":result.control["error"]})).map(Reply::Value);
                    }
                    return Err(unknown(format!(
                        "event dispatch failed: {}",
                        result.control
                    )));
                }
                let tags = result.control["flows"]
                    .as_array()
                    .ok_or_else(|| unknown("missing event flow tags"))?;
                if serial && tags.len() != 1 {
                    return Err(unknown("invalid serial event result"));
                }
                let mut bodies = result.messages.into_iter();
                let mut flows = Vec::with_capacity(tags.len());
                for tag in tags {
                    flows.push(match tag.as_str() {
                        Some("continue") => cordis_sdk_core::typed::Flow::Continue,
                        Some("break") => cordis_sdk_core::typed::Flow::Break(
                            cordis_sdk_core::Message::from_bytes(
                                signature.result.clone(),
                                bodies.next().ok_or_else(|| unknown("missing break body"))?,
                            )
                            .map_err(unknown)?,
                        ),
                        _ => return Err(unknown("invalid event flow tag")),
                    });
                }
                if bodies.next().is_some() {
                    return Err(unknown("unexpected event body"));
                }
                return Ok(Reply::Flows(flows));
            }
            Operation::Middleware {
                name,
                handler,
                signature,
            } => {
                if !self.bindings.middleware.contains_key(&name) {
                    return Err(refused("undeclared_middleware", name));
                }
                let callback: WireCallback = Rc::new(move |ctx, payload| {
                    let handler = handler.clone();
                    let signature = signature.clone();
                    Box::pin(async move {
                        let backend = ctx
                            .backend()
                            .as_any()
                            .downcast_ref::<Process>()
                            .expect("process context");
                        let next = backend.next(&payload.control)?;
                        let input = cordis_sdk_core::Message::from_bytes(
                            signature.args.clone(),
                            payload.one().map_err(unknown)?,
                        )
                        .map_err(|e| refused("invalid_argument", e))?;
                        let value = handler(ctx, input, next).await.map_err(|e| {
                            e.check_declared(&signature.errors, "middleware errors")
                        })?;
                        value.check(&signature.result).map_err(unknown)?;
                        Ok(Payload::message(value.encode(None).map_err(unknown)?))
                    })
                });
                return self
                    .register_payload(
                        "middleware_register",
                        "handler",
                        'm',
                        json!({"middleware":name}),
                        callback,
                    )
                    .await;
            }
            Operation::Run {
                name,
                args,
                terminal,
                signature,
            } => {
                if !self.bindings.middleware.contains_key(&name) {
                    return Err(refused("undeclared_middleware", name));
                }
                let encoded = args
                    .encode(None)
                    .map_err(|e| refused("invalid_argument", e))?;
                let original = encoded.clone();
                let shape = signature.clone();
                let callback: WireCallback = Rc::new(move |ctx, payload| {
                    let original = original.clone();
                    let terminal = terminal.clone();
                    let shape = shape.clone();
                    Box::pin(async move {
                        let bytes = if payload.messages.is_empty() {
                            original
                        } else {
                            payload.one().map_err(unknown)?
                        };
                        let input = cordis_sdk_core::Message::from_bytes(shape.args.clone(), bytes)
                            .map_err(|e| refused("invalid_argument", e))?;
                        let value = terminal(ctx, input)
                            .await
                            .map_err(|e| e.check_declared(&shape.errors, "terminal errors"))?;
                        value.check(&shape.result).map_err(unknown)?;
                        Ok(Payload::message(value.encode(None).map_err(unknown)?))
                    })
                });
                let id = self.registry.insert_payload('q', callback)?;
                let input = Payload::with_message(
                    json!({"context":self.token,"middleware":name,"run":id}),
                    encoded,
                );
                let result = self.channel.request_payload("middleware_run", input).await;
                if !matches!(result, Err(Failure::Unknown(_))) {
                    self.registry.remove(&id);
                }
                return cordis_sdk_core::Message::from_bytes(
                    signature.result,
                    result?.one().map_err(unknown)?,
                )
                .map(Reply::Message)
                .map_err(unknown);
            }
            Operation::Next { next, args, result } => {
                let mut control = self.args(&next, "call")?;
                control["context"] = json!(self.token);
                let input = Payload::with_message(
                    control,
                    args.encode(None)
                        .map_err(|e| refused("invalid_argument", e))?,
                );
                let value = self
                    .channel
                    .request_payload("middleware_next", input)
                    .await?;
                return cordis_sdk_core::Message::from_bytes(result, value.one().map_err(unknown)?)
                    .map(Reply::Message)
                    .map_err(unknown);
            }
            Operation::Install { factory, config } => {
                let config = config
                    .encode(None)
                    .map_err(|e| refused("invalid_argument", e))?;
                if !self.bindings.factories.contains(&factory) {
                    return Err(refused("undeclared_factory", factory));
                }
                let reply = self
                    .channel
                    .request_payload(
                        "child_install",
                        Payload::with_message(
                            json!({"context":self.token,"factory":factory}),
                            config,
                        ),
                    )
                    .await?
                    .control_only()
                    .map_err(unknown)?;
                return Ok(Reply::Handle(self.capability(
                    operation_outcome(reply)?,
                    "child",
                    None,
                )?));
            }
            Operation::ChildDispose { child } => ("child_dispose", self.args(&child, "child")?),
            Operation::Provide { service, value } => {
                let value = value
                    .encode(None)
                    .map_err(|e| refused("invalid_argument", e))?;
                if !self.bindings.provisions.contains_key(&service) {
                    return Err(refused("undeclared_provision", service));
                }
                return self
                    .channel
                    .request_payload(
                        "value_provide",
                        Payload::with_message(
                            json!({"context":self.token,"service":service}),
                            value,
                        ),
                    )
                    .await?
                    .control_only()
                    .map(Reply::Value)
                    .map_err(unknown);
            }
        };
        args["context"] = json!(self.token);
        self.channel.request(command, args).await.map(Reply::Value)
    }
}
fn operation_outcome(value: Value) -> Result<Value> {
    match value["status"].as_str() {
        Some("ok")
            if value
                .as_object()
                .is_some_and(|o| o.len() == 2 && o.contains_key("value")) =>
        {
            Ok(value["value"].clone())
        }
        Some("rejected" | "refused" | "unknown")
            if value.as_object().is_some_and(|o| o.len() == 2)
                && value["error"].as_object().is_some_and(|o| o.len() == 2) =>
        {
            let info = ErrorInfo {
                code: text(&value["error"], "code").map_err(unknown)?.into(),
                message: text(&value["error"], "message").map_err(unknown)?.into(),
            };
            Err(if value["status"] == "rejected" {
                Failure::Rejected(info)
            } else if value["status"] == "refused" {
                Failure::Refused(info)
            } else {
                Failure::Unknown(info)
            })
        }
        _ => Err(unknown("malformed operation outcome")),
    }
}
impl Backend for Process {
    fn validation(&self) -> cordis_sdk_core::Validation {
        self.channel.validation.get()
    }
    fn submit(&self, operation: Operation) -> LocalFuture<Reply> {
        let backend = self.clone();
        Box::pin(async move {
            if !backend.frame.open.get() || backend.token.is_empty() {
                return Err(refused("closed", "Context expired"));
            }
            if backend.cleanup
                && matches!(
                    operation,
                    Operation::Defer { .. }
                        | Operation::ReferenceExport { .. }
                        | Operation::Acquire { .. }
                        | Operation::Effect { .. }
                        | Operation::Scope { .. }
                        | Operation::Spawn { .. }
                        | Operation::On { .. }
                        | Operation::Middleware { .. }
                        | Operation::Install { .. }
                        | Operation::Provide { .. }
                )
            {
                return Err(refused("closed", "cleanup cannot acquire"));
            }
            let frame = backend.frame.clone();
            frame.pending.set(frame.pending.get() + 1);
            let (send, receive) = tokio::sync::oneshot::channel();
            tokio::task::spawn_local(async move {
                let result = std::panic::AssertUnwindSafe(backend.execute(operation))
                    .catch_unwind()
                    .await
                    .unwrap_or_else(|_| Err(unknown("adapter operation panicked")));
                frame.pending.set(frame.pending.get() - 1);
                frame.changed.notify_one();
                let _ = send.send(result);
            });
            receive.await.map_err(unknown)?
        })
    }
    fn observe(&self, observation: Observation) -> cordis_sdk_core::FutureResult {
        let backend = self.clone();
        Box::pin(async move {
            observation.validate()?;
            if !backend.frame.open.get() {
                return Err(refused("closed", "callback authority expired"));
            }
            let mut closed = backend.frame.closed.subscribe();
            let sequence = matches!(&observation, Observation::SequenceReady { .. });
            let (command, mut args) = match observation {
                Observation::Info => return Ok(json!({"cleanup":backend.cleanup})),
                Observation::Delay { .. } | Observation::Cancellation => {
                    let cancellation = async {
                        if let Some(mut receiver) = backend.frame.cancellation.clone() {
                            while !*receiver.borrow_and_update() {
                                if receiver.changed().await.is_err() {
                                    break;
                                }
                            }
                        } else {
                            std::future::pending::<()>().await;
                        }
                    };
                    let query = async {
                        match observation {
                            Observation::Cancellation => {
                                if backend.frame.cancellation.is_none() {
                                    return Err(refused("closed", "not a task context"));
                                }
                                cancellation.await;
                            }
                            Observation::Delay { milliseconds } => {
                                tokio::select! {
                                    _ = cancellation => {}, _ = tokio::time::sleep(Duration::from_millis(milliseconds)) => {},
                                }
                            }
                            _ => unreachable!(),
                        }
                        Ok(Value::Null)
                    };
                    return tokio::select! { result = query => result,
                    _ = closed.changed() => Err(refused("closed", "callback authority expired")) };
                }
                Observation::Metadata { name, revision } => (
                    if backend.cleanup {
                        "cleanup_metadata"
                    } else {
                        "context_metadata"
                    },
                    json!({"name":name,"revision":revision}),
                ),
                Observation::TaskJoin { task } => ("task_join", backend.args(&task, "task")?),
                Observation::SequenceReady { sequence } => {
                    ("sequence_ready", backend.args(&sequence, "sequence")?)
                }
                Observation::ChildReady { child } => {
                    ("child_ready", backend.args(&child, "child")?)
                }
            };
            args["context"] = json!(backend.token);
            let (mut send, receive) = tokio::sync::oneshot::channel();
            let frame = backend.frame.clone();
            frame.pending.set(frame.pending.get() + 1);
            tokio::task::spawn_local(async move {
                let abandoned = async {
                    tokio::select! { _=send.closed()=>{}, _=closed.changed()=>{} }
                };
                let result = backend
                    .channel
                    .observe(command, args.into(), abandoned)
                    .await
                    .and_then(|p| p.control_only().map_err(unknown));
                frame.pending.set(frame.pending.get() - 1);
                frame.changed.notify_one();
                let _ = send.send(result);
            });
            let value = receive.await.map_err(unknown)??;
            if sequence {
                return match text(&value, "completion")? {
                    "completed" => Ok(json!("Completed")),
                    "stopped" => Ok(json!("Stopped")),
                    _ => Err(unknown("invalid completion")),
                };
            }
            Ok(value)
        })
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resource_acknowledgements_preserve_uncertainty() {
        assert_eq!(
            operation_outcome(json!({"status":"ok","value":null})).unwrap(),
            Value::Null
        );
        assert!(matches!(
            operation_outcome(
                json!({"status":"rejected","error":{"code":"factory","message":"no effect"}})
            ),
            Err(Failure::Rejected(_) | Failure::Refused(_))
        ));
        assert!(matches!(
            operation_outcome(
                json!({"status":"unknown","error":{"code":"lost","message":"uncertain"}})
            ),
            Err(Failure::Unknown(_))
        ));
        for malformed in [
            Value::Null,
            json!({"status":"ok"}),
            json!({"status":"rejected","error":{"code":"missing-message"}}),
            json!({"status":"rejected","error":{"code":"x","message":"x","extra":true}}),
            json!({"status":"ok","value":null,"extra":true}),
        ] {
            assert!(matches!(
                operation_outcome(malformed),
                Err(Failure::Unknown(_))
            ));
        }
    }
}
