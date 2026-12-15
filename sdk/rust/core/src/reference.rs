//! Public object references have the same API in every Rust execution adapter.
//! The key is an opaque runtime capability carried by generated protobuf data;
//! it is never interpreted as a service name, process address or native pointer.
use crate::{Context, Descriptor, Message, ResourceObject, Result, backend::Operation};
use std::rc::Rc;
use std::{cell::RefCell, collections::BTreeSet};

/// Confirmed interface identities for one adapter activation. Concurrent
/// initial exports can each define the same interface without waiting on
/// another object's admission, failure or cancellation.
#[derive(Default)]
pub struct Bindings(RefCell<BTreeSet<String>>);
impl Bindings {
    pub fn select(&self, descriptor: &Descriptor) -> crate::Value {
        let id = descriptor.digest();
        if self.0.borrow().contains(id) {
            crate::json!({"binding":id})
        } else {
            crate::json!({"definition":descriptor.interface()})
        }
    }
    pub fn accept(&self, descriptor: &Descriptor, mut reply: crate::Value) -> Result<crate::Value> {
        let key = reply
            .get_mut("reference")
            .filter(|v| v.is_string())
            .map(crate::Value::take)
            .ok_or_else(|| crate::typed::violation("missing reference reply"))?;
        if let Some(id) = reply.get("binding").and_then(crate::Value::as_str) {
            if id != descriptor.digest() {
                return Err(crate::typed::violation("interface binding mismatch"));
            }
            self.0.borrow_mut().insert(id.to_owned());
        }
        Ok(key)
    }
}

#[derive(Clone)]
pub struct InterfaceRef {
    key: String,
    descriptor: Descriptor,
}
impl InterfaceRef {
    pub fn from_key(key: String, descriptor: Descriptor) -> Self {
        Self { key, descriptor }
    }
    pub fn key(&self) -> &str {
        &self.key
    }

    /// A known refusal has not transferred ownership: the exporter still owns
    /// its implementation. Unknown admission retains the adapter slot for scope
    /// recovery. Exporting should precede work whose only inverse is close().
    pub async fn export(
        ctx: &Context,
        descriptor: Descriptor,
        object: Rc<dyn ResourceObject>,
    ) -> Result<Self> {
        let value = ctx
            .value(Operation::ReferenceExport {
                descriptor: descriptor.clone(),
                object,
            })
            .await?;
        let key = value
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| crate::typed::violation("missing interface reference"))?;
        Ok(Self::from_key(key, descriptor))
    }
    pub async fn invoke(&self, ctx: &Context, method: &str, args: Message) -> Result<Message> {
        ctx.message(Operation::ReferenceInvoke {
            key: self.key.clone(),
            digest: self.descriptor.digest().to_owned(),
            descriptor: self.descriptor.clone(),
            method: method.into(),
            args,
        })
        .await
    }
    pub async fn dispose(&self, ctx: &Context) -> Result<()> {
        ctx.value(Operation::ReferenceDispose {
            key: self.key.clone(),
        })
        .await
        .map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_host_acknowledgement_binds_the_definition() {
        let descriptor =
            Descriptor::new(cordis_contract::Interface::value_dispatch(false)).unwrap();
        let bindings = Bindings::default();
        let first = bindings.select(&descriptor);
        assert!(first.get("definition").is_some());
        let reply = crate::json!({"reference":"r1"});
        assert_eq!(bindings.accept(&descriptor, reply).unwrap(), "r1");
        assert_eq!(bindings.select(&descriptor), first);
        let reply = crate::json!({"reference":"r2","binding":descriptor.digest()});
        assert_eq!(bindings.accept(&descriptor, reply).unwrap(), "r2");
        assert_eq!(
            bindings.select(&descriptor),
            crate::json!({"binding":descriptor.digest()})
        );
        assert_eq!(Bindings::default().select(&descriptor), first);
    }
}
