//! Encoding-independent binding for transferable interface objects. Execution
//! adapters implement Object once; the runtime supplies scope ownership and
//! caller-preserving dispatch for every combination of execution backends.
use crate::{Body, Result, refused, service_failure};
use cordis_contract::{Descriptor, portable::Value};
use cordis_runtime::{BoxFuture, Context};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;

/// One table per exporting activation. A binding selects a schema, never
/// a callback or an object. The resource layer still admits each export.
#[derive(Default)]
pub struct Interfaces(Mutex<Definitions>);

#[derive(Default)]
struct Definitions {
    entries: BTreeMap<String, Descriptor>,
    bytes: usize,
}

impl Interfaces {
    fn resolve(&self, selection: &Value) -> Result<(Descriptor, Option<String>)> {
        let fields = selection
            .as_object()
            .filter(|o| o.len() == 1)
            .ok_or_else(|| refused("invalid_argument", "expected one interface selection"))?;
        if let Some(id) = fields.get("binding").and_then(Value::as_str) {
            let descriptor = self
                .0
                .lock()
                .unwrap()
                .entries
                .get(id)
                .cloned()
                .ok_or_else(|| refused("unknown_interface", "unbound interface"))?;
            return Ok((descriptor, None));
        }
        let input = fields
            .get("definition")
            .ok_or_else(|| refused("invalid_argument", "missing interface definition"))?;
        let descriptor =
            cordis_contract::portable::decode(input).map_err(|e| refused("invalid_argument", e))?;
        let id = descriptor.digest().to_owned();
        let mut table = self.0.lock().unwrap();
        if let Some(existing) = table.entries.get(&id) {
            return Ok((existing.clone(), Some(id)));
        }
        // Bound retained metadata, not the set of interfaces a plugin may
        // export. Never evict an acknowledged binding while its peer is live.
        if table.entries.len() >= 1024 || table.bytes + descriptor.canonical_len() > 8 * 1024 * 1024
        {
            return Ok((descriptor, None));
        }
        table.bytes += descriptor.canonical_len();
        table.entries.insert(id.clone(), descriptor.clone());
        Ok((descriptor, Some(id)))
    }

    /// Definition and first export share one admission and acknowledgement.
    pub async fn publish(
        &self,
        ctx: &Context,
        selection: &Value,
        object: Arc<dyn Object>,
    ) -> Result<Value> {
        let (descriptor, binding) = self.resolve(selection)?;
        let key = export(ctx, descriptor, object).await?;
        let mut reply = Value::Object(Default::default());
        reply["reference"] = key.into();
        if let Some(id) = binding {
            reply["binding"] = id.into();
        }
        Ok(reply)
    }
}

pub trait Object: Send + Sync + 'static {
    fn invoke(&self, ctx: Context, method: String, args: Body) -> BoxFuture<'_, Result<Body>>;
    fn close(&self, ctx: Context) -> BoxFuture<'_, Result<()>>;
}
struct Export {
    descriptor: Descriptor,
    object: Arc<dyn Object>,
}

/// Export an implementation, never a global service name. The exact descriptor
/// travels with the host object and is checked before a consumer calls it.
pub async fn export(
    ctx: &Context,
    descriptor: Descriptor,
    object: Arc<dyn Object>,
) -> Result<String> {
    ctx.export_reference(
        "interface object",
        Export { descriptor, object },
        |value, ctx| async move {
            value
                .object
                .close(ctx)
                .await
                .map_err(cordis_runtime::Error::Portable)
        },
    )
    .await
    .map_err(|error| match error {
        // The resource layer detects recovery cycles before taking ownership.
        // Preserve that known refusal so adapters can drop their reserved slot.
        cordis_runtime::Error::WouldDeadlock => refused(
            "would_deadlock",
            "interface export would create a recovery cycle",
        ),
        other => service_failure(other),
    })
}

/// Invoke using the receiving caller's context. No dependency-name lookup or
/// provider selection occurs here: the reference already selects one object.
pub async fn invoke(
    ctx: &Context,
    key: &str,
    expected: &str,
    method: &str,
    args: Body,
) -> Result<Body> {
    let reference = ctx.reference::<Export>(key).map_err(service_failure)?;
    let expected = expected.to_owned();
    let method = method.to_owned();
    reference
        .call(ctx, move |target, ctx| {
            Box::pin(async move {
                let result = async {
                    if expected != target.descriptor.digest() {
                        return Err(refused(
                            "interface_mismatch",
                            "reference does not implement the requested interface",
                        ));
                    }
                    let signature = cordis_contract::portable::method(
                        &target.descriptor.interface().methods,
                        &method,
                    )
                    .map_err(|e| refused("unknown_method", e))?;
                    let args = args
                        .into_message(&signature.args)
                        .map_err(|e| refused("invalid_argument", e))?;
                    let value = target
                        .object
                        .invoke(ctx, method, args.into())
                        .await
                        .map_err(|e| e.check_declared(&signature.errors, "interface result"))?;
                    value
                        .into_message(&signature.result)
                        .map(Into::into)
                        .map_err(crate::unknown)
                }
                .await;
                Ok(result)
            })
        })
        .await
        .map_err(service_failure)?
}

pub async fn dispose(ctx: &Context, key: &str) -> Result<()> {
    match ctx.find_reference::<Export>(key) {
        Ok(Some(reference)) => reference.dispose().await.map_err(service_failure),
        // A successfully released export is withdrawn. Releasing it again has
        // no effect; failed cleanup stays registered and returns its evidence.
        Ok(None) => Ok(()),
        Err(error) => Err(service_failure(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cordis_contract::{Interface, portable};
    fn selection() -> Value {
        let descriptor = Descriptor::new(Interface::value_dispatch(false)).unwrap();
        let mut input = Value::Object(Default::default());
        input["definition"] = portable::encode(&descriptor);
        input
    }
    #[test]
    fn registered_definitions_are_activation_local_and_idempotent() {
        let table = Interfaces::default();
        let definition = selection();
        let (first, id) = table.resolve(&definition).unwrap();
        let (again, repeated) = table.resolve(&definition).unwrap();
        assert_eq!(id, repeated);
        assert!(std::ptr::eq(first.interface(), again.interface()));
        let mut bound = Value::Object(Default::default());
        bound["binding"] = id.unwrap().into();
        assert!(Interfaces::default().resolve(&bound).is_err());
        let (cached, ack) = table.resolve(&bound).unwrap();
        assert!(std::ptr::eq(first.interface(), cached.interface()));
        assert!(ack.is_none());
        bound["definition"] = definition["definition"].clone();
        assert!(table.resolve(&bound).is_err());
        assert!(table.resolve(&definition["definition"]).is_err());
    }
    #[test]
    fn full_table_honours_known_bindings_and_accepts_new_objects() {
        let table = Interfaces::default();
        let mut input = selection();
        let (_, id) = table.resolve(&input).unwrap();
        table.0.lock().unwrap().bytes = 8 * 1024 * 1024;
        input["definition"]["capabilities"] = Value::Array(vec!["other".into()]);
        assert!(table.resolve(&input).unwrap().1.is_none());
        assert_eq!(table.resolve(&selection()).unwrap().1, id);
    }
}
