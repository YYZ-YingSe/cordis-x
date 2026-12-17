//! Standard protobuf parsing with Cordis value/authority constraints.
//! Binary encodings are not canonical: correctness is stated on decoded values.
mod audit;
mod plan;
mod schema;
pub use audit::audit_binary;
use schema::{Schema, Scope};

use crate::depth::check_depth;
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message;
use prost_reflect::{
    DescriptorPool, DynamicMessage, Kind, MessageDescriptor, ReflectMessage, Value,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    sync::{Arc, OnceLock},
};

pub use crate::depth::MAX_DEPTH;
pub const MAX_DESCRIPTOR_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessageContract {
    message: Arc<str>,
    #[serde(with = "schema")]
    descriptor: Arc<Schema>,
    #[serde(skip)]
    resolved: Arc<OnceLock<Result<Arc<ResolvedMessage>, String>>>,
    // Local binding policy, never deserialized from a peer's descriptor.
    #[serde(skip, default = "crate::Validation::contract")]
    validation: crate::Validation,
}
#[derive(Debug)]
struct ResolvedMessage {
    message: OnceLock<Result<MessageDescriptor, String>>,
    plan: OnceLock<plan::Plan>,
    owner: Arc<Schema>,
}

pub(crate) fn prepare_messages(
    messages: &mut [(&MessageContract, String)],
) -> Result<(), crate::Difference> {
    let scope = Scope::prepare(messages);
    for (shape, path) in messages {
        shape
            .resolve_in(&scope, false)
            .map_err(|error| crate::Difference {
                path: path.clone(),
                message: error,
            })?;
    }
    Ok(())
}

impl PartialEq for MessageContract {
    fn eq(&self, other: &Self) -> bool {
        self.message == other.message && Arc::ptr_eq(&self.descriptor, &other.descriptor)
    }
}
impl Eq for MessageContract {}
impl MessageContract {
    pub fn new(message: impl Into<String>, descriptor: &[u8]) -> Result<Self, String> {
        Ok(Self {
            message: message.into().into(),
            descriptor: Schema::intern(&STANDARD.encode(compact_descriptor(descriptor)?)),
            resolved: Default::default(),
            validation: crate::Validation::Contract,
        })
    }
    pub fn json_value() -> Self {
        Self::standard("google.protobuf.Value")
    }
    pub fn standard(name: &str) -> Self {
        Self {
            message: name.into(),
            descriptor: Schema::intern(include_str!(env!("CORDIS_RUNTIME_SCHEMA")).trim()),
            resolved: Default::default(),
            validation: crate::Validation::Contract,
        }
    }
    pub fn parse_json(&self, value: &serde_json::Value) -> Result<DynamicMessage, String> {
        use serde::de::IntoDeserializer;
        crate::portable::validate(value, 0)?;
        json_precision(self.resolve()?, value, 0)?;
        let message =
            DynamicMessage::deserialize(self.resolve()?.clone(), value.into_deserializer())
                .map_err(|e| e.to_string())?;
        self.validate(&message, crate::Validation::Audit)?;
        Ok(message)
    }
    pub fn to_json<T: Message>(&self, message: &T) -> Result<serde_json::Value, String> {
        let message =
            DynamicMessage::decode(self.resolve()?.clone(), message.encode_to_vec().as_slice())
                .map_err(|e| e.to_string())?;
        self.validate(&message, crate::Validation::Audit)?;
        serde_json::to_value(&message).map_err(|e| e.to_string())
    }
    /// Receiving-domain validation. Structural and declared field constraints
    /// are independent of the transport's buffer capacity.
    pub fn parse_binary(&self, bytes: &[u8]) -> Result<DynamicMessage, String> {
        if self.validation.audits() {
            audit_binary(bytes, self.resolve()?)?;
        }
        let message =
            DynamicMessage::decode(self.resolve()?.clone(), bytes).map_err(|e| e.to_string())?;
        self.validate(&message, self.validation)?;
        Ok(message)
    }
    /// Physical pool membership is not contract identity. Compare interned
    /// sources and names without scanning descriptor text on each delivery.
    pub fn same_message(&self, other: &Self) -> Result<bool, String> {
        if self == other {
            if let Some(result) = self.resolved.get().or_else(|| other.resolved.get()) {
                result.as_ref().map_err(Clone::clone)?;
            } else if !self.descriptor.has_root(&self.message)? {
                self.resolved()?;
            }
            return Ok(true);
        }
        self.resolved()?;
        other.resolved()?;
        Ok(false)
    }
    pub fn validation(&self) -> crate::Validation {
        self.validation
    }
    pub fn with_validation(&self, validation: crate::Validation) -> Self {
        Self {
            validation,
            ..self.clone()
        }
    }
    /// Check opaque business bytes only when the host requires field checking.
    /// Forwarders in contract mode never materialize the business object.
    pub fn check_binary(&self, bytes: &[u8]) -> Result<(), String> {
        if self.validation.checks_fields() {
            self.parse_binary(bytes)?;
        }
        Ok(())
    }
    pub fn message(&self) -> &str {
        &self.message
    }
    pub fn descriptor(&self) -> &str {
        self.descriptor.encoded()
    }
    pub fn resolve(&self) -> Result<&MessageDescriptor, String> {
        let root = self.resolve_in(&Scope::default(), true)?;
        root.message
            .get_or_init(|| root.owner.reflect(&self.message))
            .as_ref()
            .map_err(Clone::clone)
    }
    fn validate(
        &self,
        message: &DynamicMessage,
        validation: crate::Validation,
    ) -> Result<(), String> {
        if !validation.checks_fields() {
            return Ok(());
        }
        let resolved = self.resolved()?;
        resolved
            .plan
            .get_or_init(|| plan::Plan::new(&message.descriptor()))
            .validate(message, validation)
    }
    fn resolved(&self) -> Result<&ResolvedMessage, String> {
        self.resolve_in(&Scope::default(), false)
    }
    fn resolve_in(&self, scope: &Scope, reflect: bool) -> Result<&ResolvedMessage, String> {
        self.resolved
            .get_or_init(|| scope.resolve(&self.descriptor, &self.message, reflect))
            .as_deref()
            .map_err(Clone::clone)
    }
}
pub fn decode_bytes(text: &str) -> Result<Vec<u8>, String> {
    if text.len() > MAX_DESCRIPTOR_BYTES.div_ceil(3) * 4 {
        return Err("protobuf descriptor exceeds byte limit".into());
    }
    let bytes = STANDARD.decode(text).map_err(|e| e.to_string())?;
    if bytes.len() > MAX_DESCRIPTOR_BYTES || STANDARD.encode(&bytes) != text {
        return Err("invalid base64 payload".into());
    }
    Ok(bytes)
}
pub fn option(options: &DynamicMessage, name: &str) -> Option<Value> {
    let extension = options
        .descriptor()
        .parent_pool()
        .get_extension_by_name(name)?;
    options
        .has_extension(&extension)
        .then(|| options.get_extension(&extension).into_owned())
}
pub fn flag(options: &DynamicMessage, name: &str) -> bool {
    option(options, name) == Some(Value::Bool(true))
}
pub fn semantics(message: &MessageDescriptor) -> i32 {
    match option(&message.options(), "cordis.schema.semantics") {
        Some(Value::EnumNumber(v)) => v,
        _ => 0,
    }
}
const STANDARD_DATA: &[(&str, &[&str])] = include!(env!("CORDIS_STANDARD_DATA"));

fn data_message(name: &str) -> Result<(), String> {
    if matches!(name, "cordis.data.Lease" | "cordis.data.Child")
        || name.starts_with("cordis.schema.")
    {
        return Err("resource capabilities and schema metadata are not DTOs".into());
    }
    if name.starts_with("google.protobuf.")
        && !STANDARD_DATA
            .iter()
            .any(|(_, messages)| messages.contains(&name))
    {
        return Err(format!("{name}: unsupported well-known data message"));
    }
    Ok(())
}
fn explicit_oneofs(m: &MessageDescriptor) -> impl Iterator<Item = prost_reflect::OneofDescriptor> {
    m.oneofs().filter(|o| {
        !o.fields()
            .all(|f| f.field_descriptor_proto().proto3_optional.unwrap_or(false))
    })
}
/// Schema-level checks, including a least fixed point for inhabited recursive types.
pub fn check_schema(pool: &DescriptorPool) -> Result<(), String> {
    let messages: Vec<_> = pool
        .all_messages()
        .filter(|m| {
            !m.full_name().starts_with("google.protobuf.")
                && !m.full_name().starts_with("cordis.schema.")
        })
        .collect();
    if messages.len() > 4096 {
        return Err("too many message declarations".into());
    }
    for m in &messages {
        if m.parent_file().file_descriptor_proto().syntax() != "proto3" {
            return Err(format!(
                "{}: only proto3 data declarations are supported",
                m.full_name()
            ));
        }
        let sem = semantics(m);
        if !(0..=3).contains(&sem) {
            return Err("unknown message semantics".into());
        }
        if sem != 0 {
            let oneofs: Vec<_> = explicit_oneofs(m).collect();
            if oneofs.len() != 1 || oneofs[0].fields().count() != m.fields().count() {
                return Err(format!(
                    "{}: option/nullable/variant must contain exactly one oneof and no other fields",
                    m.full_name()
                ));
            }
            if sem == 1 || sem == 2 {
                let names: BTreeSet<_> = m.fields().map(|f| f.name().to_owned()).collect();
                let expected = if sem == 1 {
                    ["none", "some"]
                } else {
                    ["null", "value"]
                };
                if names != expected.into_iter().map(str::to_owned).collect() {
                    return Err(format!(
                        "{}: invalid tagged optional branches",
                        m.full_name()
                    ));
                }
                let empty = m.get_field_by_name(expected[0]).unwrap();
                if !matches!(empty.kind(), Kind::Enum(e) if e.full_name() == "cordis.data.Null" && e.values().count()==1 && e.get_value(0).is_some_and(|v|v.name()=="NULL_VALUE"))
                {
                    return Err("empty branch must use cordis.data.Null".into());
                }
                if sem == 2
                    && matches!(m.get_field_by_name("value").unwrap().kind(), Kind::Message(child) if semantics(&child) == 2 || child.full_name() == "cordis.data.DynamicValue")
                {
                    return Err("redundant nullable must be normalized in the schema".into());
                }
            }
        }
        for field in m.fields() {
            let opts = field.options();
            if flag(&opts, "cordis.schema.shared_list")
                && !(field.is_list() && matches!(field.kind(), Kind::Message(_)))
            {
                return Err(format!(
                    "{}: shared_list requires repeated messages",
                    field.full_name()
                ));
            }
            if flag(&opts, "cordis.schema.required")
                && (!field.supports_presence()
                    || field.containing_oneof().is_some_and(|o| {
                        o.fields()
                            .any(|f| !f.field_descriptor_proto().proto3_optional.unwrap_or(false))
                    }))
            {
                return Err(format!(
                    "{}: required needs an optional scalar or singular message; use selected for oneof",
                    field.full_name()
                ));
            }
            if option(&opts, "cordis.schema.exact_size").is_some()
                && !(field.is_list()
                    || field.is_map()
                    || matches!(field.kind(), Kind::Bytes | Kind::String))
            {
                return Err("exact_size requires a container, bytes or string".into());
            }
            if option(&opts, "cordis.schema.minimum").is_some()
                || option(&opts, "cordis.schema.maximum").is_some()
            {
                if !matches!(
                    field.kind(),
                    Kind::Int32
                        | Kind::Sint32
                        | Kind::Sfixed32
                        | Kind::Int64
                        | Kind::Sint64
                        | Kind::Sfixed64
                        | Kind::Uint32
                        | Kind::Fixed32
                        | Kind::Uint64
                        | Kind::Fixed64
                ) || field.is_list()
                    || field.is_map()
                {
                    return Err("integer bounds require a singular integer".into());
                }
                let (min, max) = match field.kind() {
                    Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => {
                        (i32::MIN as i128, i32::MAX as i128)
                    }
                    Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => {
                        (i64::MIN as i128, i64::MAX as i128)
                    }
                    Kind::Uint32 | Kind::Fixed32 => (0, u32::MAX as i128),
                    _ => (0, u64::MAX as i128),
                };
                let min = match option(&opts, "cordis.schema.minimum") {
                    Some(Value::I64(n)) => min.max(n as i128),
                    _ => min,
                };
                let max = match option(&opts, "cordis.schema.maximum") {
                    Some(Value::I64(n)) => max.min(n as i128),
                    _ => max,
                };
                if min > max {
                    return Err("empty integer interval".into());
                }
            }
            if field.is_map()
                && matches!(option(&opts,"cordis.schema.exact_size"),Some(Value::U32(n)) if n>2)
            {
                let Kind::Message(entry) = field.kind() else {
                    unreachable!()
                };
                if matches!(entry.get_field(1).unwrap().kind(), Kind::Bool) {
                    return Err("bool map has at most two distinct keys".into());
                }
            }
            if let Kind::Message(child) = field.kind()
                && !child.is_map_entry()
            {
                data_message(child.full_name())?;
            }
        }
    }
    let mut inhabited = BTreeSet::new();
    loop {
        let before = inhabited.len();
        for m in &messages {
            let field_ok = |f: &prost_reflect::FieldDescriptor| match if f.is_map() {
                let Kind::Message(entry) = f.kind() else {
                    unreachable!()
                };
                entry.get_field(2).unwrap().kind()
            } else {
                f.kind()
            } {
                Kind::Message(child) => {
                    inhabited.contains(child.full_name())
                        || child.full_name().starts_with("google.protobuf.")
                }
                _ => true,
            };
            let required_ok=m.fields().filter(|f| flag(&f.options(),"cordis.schema.required") || matches!(option(&f.options(),"cordis.schema.exact_size"),Some(Value::U32(n)) if n>0)).all(|f| field_ok(&f));
            let choice_ok = explicit_oneofs(m)
                .filter(|o| semantics(m) != 0 || flag(&o.options(), "cordis.schema.selected"))
                .all(|o| o.fields().any(|f| field_ok(&f)));
            if required_ok && choice_ok {
                inhabited.insert(m.full_name().to_owned());
            }
        }
        if inhabited.len() == before {
            break;
        }
    }
    for m in messages {
        if !inhabited.contains(m.full_name()) {
            return Err(format!(
                "{}: recursive type has no finite value",
                m.full_name()
            ));
        }
    }
    Ok(())
}
pub fn validate(message: &DynamicMessage) -> Result<(), String> {
    validate_with(message, crate::Validation::Audit)
}
pub fn validate_with(
    message: &DynamicMessage,
    validation: crate::Validation,
) -> Result<(), String> {
    if !validation.checks_fields() {
        return Ok(());
    }
    plan::Plan::new(&message.descriptor()).validate(message, validation)
}

/// Well-known descriptors are supplied by protobuf runtimes, not repeated in every contract.
pub fn compact_descriptor(bytes: &[u8]) -> Result<Vec<u8>, String> {
    if bytes.len() > MAX_DESCRIPTOR_BYTES {
        return Err("descriptor byte limit exceeded".into());
    }
    let desc = DescriptorPool::global()
        .get_message_by_name("google.protobuf.FileDescriptorSet")
        .expect("standard descriptor");
    let mut set = DynamicMessage::decode(desc, bytes).map_err(|e| e.to_string())?;
    let field = set.descriptor().get_field_by_name("file").unwrap();
    let Value::List(files) = set.get_field_mut(&field) else {
        unreachable!()
    };
    let before = files.len();
    files.retain(|file| match file {Value::Message(file)=>!matches!(file.get_field_by_name("name").as_deref(),Some(Value::String(name)) if name.starts_with("google/protobuf/")),_=>false});
    Ok(if files.len() == before {
        bytes.to_vec()
    } else {
        set.encode_to_vec()
    })
}

/// ProtoJSON can accept numeric spellings of int64. Bound those spellings to
/// exactly representable JSON integers; the full integer domain uses strings.
fn json_precision(
    desc: &MessageDescriptor,
    value: &serde_json::Value,
    depth: usize,
) -> Result<(), String> {
    if depth > MAX_DEPTH {
        return Err("message nesting limit exceeded".into());
    }
    let scalar = |kind: &Kind, value: &serde_json::Value| -> Result<(), String> {
        if matches!(
            kind,
            Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 | Kind::Uint64 | Kind::Fixed64
        ) && value.is_number()
            && value
                .as_f64()
                .is_none_or(|n| n.abs() > crate::portable::MAX_INTEGER as f64)
        {
            return Err(
                "int64/uint64 outside the JSON safe range must use a decimal string".into(),
            );
        }
        Ok(())
    };
    if desc.full_name().starts_with("google.protobuf.") {
        if desc.parent_file().name() == "google/protobuf/wrappers.proto" {
            if value.is_null() {
                return Err("scalar message requires a value".into());
            }
            return scalar(&desc.get_field(1).unwrap().kind(), value);
        }
        return Ok(());
    }
    let Some(object) = value.as_object() else {
        return Ok(());
    };
    for field in desc.fields() {
        let value = object
            .get(field.json_name())
            .or_else(|| object.get(field.name()));
        let Some(value) = value.filter(|v| !v.is_null()) else {
            continue;
        };
        let (kind, values) = if field.is_map() {
            let Kind::Message(entry) = field.kind() else {
                unreachable!()
            };
            (
                entry.get_field(2).unwrap().kind(),
                value
                    .as_object()
                    .map(|m| m.values().collect::<Vec<_>>())
                    .unwrap_or_default(),
            )
        } else if field.is_list() {
            (
                field.kind(),
                value
                    .as_array()
                    .map(|v| v.iter().collect::<Vec<_>>())
                    .unwrap_or_default(),
            )
        } else {
            (field.kind(), vec![value])
        };
        for value in values {
            scalar(&kind, value)?;
            if let Kind::Message(child) = &kind {
                json_precision(child, value, depth + 1)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    use prost_reflect::prost_types::{DescriptorProto, FileDescriptorProto, FileDescriptorSet};

    fn data_file(name: &str, package: &str) -> FileDescriptorProto {
        FileDescriptorProto {
            name: Some(format!("{package}/{name}.proto")),
            package: Some(package.into()),
            syntax: Some("proto3".into()),
            message_type: vec![DescriptorProto {
                name: Some(name.into()),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn shape(name: &str, files: Vec<FileDescriptorProto>) -> MessageContract {
        MessageContract::new(name, &FileDescriptorSet { file: files }.encode_to_vec()).unwrap()
    }

    fn pair(
        left: &MessageContract,
        right: &MessageContract,
    ) -> Result<crate::Descriptor, crate::Difference> {
        let mut interface = crate::Interface::value_dispatch(false);
        interface.methods =
            crate::Dispatch::Dynamic(crate::Method::new(left.clone(), right.clone()));
        crate::Descriptor::new(interface)
    }

    #[test]
    fn concurrent_decoding_shares_source_root_and_plan_until_last_user_releases() {
        let original = shape("shared.Record", vec![data_file("Record", "shared")]);
        let json = serde_json::to_string(&original).unwrap();
        let source = Arc::downgrade(&original.descriptor);
        let copies = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        let copy: MessageContract = serde_json::from_str(&json).unwrap();
                        copy.with_validation(crate::Validation::Audit)
                            .parse_binary(&[])
                            .unwrap();
                        copy
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect::<Vec<_>>()
        });
        let root = original.resolved().unwrap();
        assert!(root.plan.get().is_some());
        for copy in &copies {
            assert!(std::ptr::eq(original.descriptor(), copy.descriptor()));
            assert!(std::ptr::eq(root, copy.resolved().unwrap()));
            assert_eq!(serde_json::to_string(copy).unwrap(), json);
            assert_eq!(copy.validation(), crate::Validation::Contract);
        }
        drop((original, copies));
        assert!(source.upgrade().is_none());
        let fresh: MessageContract = serde_json::from_str(&json).unwrap();
        assert_eq!(fresh.resolve().unwrap().full_name(), "shared.Record");
    }

    #[test]
    fn malformed_source_is_rejected_at_resolution() {
        let bad: MessageContract =
            serde_json::from_str(r#"{"message":"test.Msg","descriptor":"!invalid!"}"#).unwrap();
        assert!(bad.resolve().is_err());
        assert!(bad.same_message(&bad).is_err());
    }

    #[test]
    fn admission_and_identity_release_reflection_until_dynamic_use() {
        let files = vec![data_file("Value", "admission")];
        let a = shape("admission.Value", files.clone());
        let b = shape(".admission.Value", files.clone());
        let _descriptor = pair(&a, &b).unwrap();
        assert!(
            a.same_message(&shape("admission.Value", files.clone()))
                .unwrap()
        );
        assert!(!a.descriptor.has_pool());
        assert!(pair(&a, &shape("admission.Missing", files)).is_err());
        assert!(!a.descriptor.has_pool());
        let value = b.parse_binary(&[]).unwrap();
        assert!(a.descriptor.has_pool());
        assert_eq!(&value.descriptor(), a.resolve().unwrap());
        assert!(
            b.with_validation(crate::Validation::Audit)
                .parse_binary(&[8, 1])
                .is_err()
        );
    }

    #[test]
    fn invalid_schema_fails_at_admission_before_reflection() {
        let mut invalid = data_file("Root", "invalid");
        invalid.syntax = Some("proto2".into());
        let contract = shape("invalid.Root", vec![invalid]);
        assert!(pair(&contract, &contract).is_err());
        assert!(!contract.descriptor.has_pool());
        assert!(contract.resolve().is_err());
    }

    #[test]
    fn fresh_signatures_reuse_root_checks_without_holding_the_interface_pool() {
        let base = data_file("Base", "identity");
        let mut top = data_file("Top", "identity");
        top.dependency.push(base.name.clone().unwrap());
        let signature = shape("identity.Base", vec![base.clone()]);
        let codec = shape("identity.Base", vec![base.clone()]);
        let missing = shape("identity.Top", vec![base.clone()]);
        let owner = {
            let left = shape("identity.Base", vec![base.clone()]);
            let right = shape("identity.Top", vec![base, top]);
            let _descriptor = pair(&left, &right).unwrap();
            assert!(signature.same_message(&codec).unwrap());
            assert!(signature.resolved.get().is_none());
            assert!(codec.resolved.get().is_none());
            Arc::downgrade(&right.descriptor)
        };
        assert!(owner.upgrade().is_none());
        assert!(codec.same_message(&signature).unwrap());
        assert!(codec.resolved.get().is_none());
        assert!(missing.same_message(&missing).is_err());
        assert!(
            signature
                .resolve()
                .unwrap()
                .parent_pool()
                .get_message_by_name("identity.Top")
                .is_none()
        );
    }

    #[test]
    fn nested_sources_share_a_graph_but_keep_their_own_message_identity() {
        let base = data_file("Base", "scoped");
        let mut top = data_file("Top", "scoped");
        top.dependency.push(base.name.clone().unwrap());
        let closure = vec![base.clone(), top];
        let narrow = shape("scoped.Base", vec![base.clone()]);
        let wide = shape("scoped.Top", closure.clone());
        let descriptor = pair(&narrow, &wide).unwrap();
        assert_eq!(
            narrow.resolve().unwrap().parent_pool(),
            wide.resolve().unwrap().parent_pool()
        );
        let independent = shape("scoped.Base", vec![base.clone()]);
        assert!(narrow.same_message(&independent).unwrap());
        assert!(independent.same_message(&narrow).unwrap());
        assert!(independent.resolved.get().is_none());
        assert!(
            independent
                .resolve()
                .unwrap()
                .parent_pool()
                .get_message_by_name("scoped.Top")
                .is_none()
        );
        assert!(!narrow.same_message(&shape("scoped.Base", closure)).unwrap());
        assert!(pair(&shape("scoped.Top", vec![base]), &wide).is_err());
        let owner = Arc::downgrade(&wide.descriptor);
        drop((descriptor, wide));
        assert!(owner.upgrade().is_some());
        drop(narrow);
        assert!(owner.upgrade().is_none());
    }

    #[test]
    fn overlapping_sources_share_indexes_without_changing_their_portable_scope() {
        let base = data_file("Base", "siblings");
        let member = |name: &str| {
            let mut file = data_file(name, "siblings");
            file.dependency.push(base.name.clone().unwrap());
            shape(&format!("siblings.{name}"), vec![base.clone(), file])
        };
        let left = member("Left");
        let right = member("Right");
        let wire = serde_json::to_string(&left).unwrap();
        let descriptor = pair(&left, &right).unwrap();
        assert_eq!(
            left.resolve().unwrap().parent_pool(),
            right.resolve().unwrap().parent_pool()
        );
        assert_eq!(wire, serde_json::to_string(&left).unwrap());
        let isolated: MessageContract = serde_json::from_str(&wire).unwrap();
        assert!(
            isolated
                .resolve()
                .unwrap()
                .parent_pool()
                .get_message_by_name("siblings.Right")
                .is_none()
        );
        let index = Arc::downgrade(&left.resolved().unwrap().owner);
        drop((descriptor, left, right));
        assert!(index.upgrade().is_none());
    }

    #[test]
    fn a_sibling_cannot_supply_an_undeclared_root_or_a_missing_import() {
        let a = data_file("A", "declared");
        let mut b = data_file("B", "declared");
        b.dependency.push(a.name.clone().unwrap());
        let wide = shape("declared.B", vec![a.clone(), b.clone()]);
        assert!(pair(&shape("declared.B", vec![a]), &wide).is_err());
        assert!(pair(&wide, &shape("declared.B", vec![b])).is_err());
    }

    #[test]
    fn unrelated_extension_declarations_are_not_visible_to_siblings() {
        use prost_reflect::prost_types::FieldDescriptorProto;
        let make = |name: &str| {
            let mut file = data_file(name, "options_scope");
            file.dependency
                .push("google/protobuf/descriptor.proto".into());
            file
        };
        let mut options = make("Options");
        options.extension.push(FieldDescriptorProto {
            name: Some("custom".into()),
            number: Some(55001),
            extendee: Some(".google.protobuf.MessageOptions".into()),
            label: Some(1),
            r#type: Some(8),
            ..Default::default()
        });
        let left = shape("options_scope.Options", vec![options]);
        let right = shape("options_scope.Record", vec![make("Record")]);
        pair(&left, &right).unwrap();
        assert_eq!(
            left.resolve()
                .unwrap()
                .parent_pool()
                .all_extensions()
                .count(),
            1
        );
        assert_eq!(
            right
                .resolve()
                .unwrap()
                .parent_pool()
                .all_extensions()
                .count(),
            0
        );
    }

    #[test]
    fn same_filename_and_type_with_different_bytes_never_share() {
        let a = data_file("A", "versions");
        let mut changed = a.clone();
        changed.message_type.push(DescriptorProto {
            name: Some("Extra".into()),
            ..Default::default()
        });
        let left = shape("versions.A", vec![a]);
        let right = shape("versions.A", vec![changed, data_file("B", "versions")]);
        pair(&left, &right).unwrap();
        assert!(!left.same_message(&right).unwrap());
        assert!(
            left.resolve()
                .unwrap()
                .parent_pool()
                .get_message_by_name("versions.Extra")
                .is_none()
        );
    }

    #[test]
    fn portable_files_are_unique_ordered_and_cannot_supply_standard_definitions() {
        let base = data_file("Base", "demo");
        let mut child = data_file("Child", "demo");
        child.dependency.push(base.name.clone().unwrap());
        child
            .dependency
            .push("google/protobuf/timestamp.proto".into());
        let files = vec![base.clone(), child.clone()];
        shape("demo.Child", files.clone()).resolve().unwrap();
        assert!(shape("google.protobuf.Timestamp", files).resolve().is_err());
        assert!(
            shape("demo.Child", vec![child, base.clone()])
                .resolve()
                .is_err()
        );
        let mut other = base.clone();
        for name in ["Base", "Replacement"] {
            other.message_type[0].name = Some(name.into());
            assert!(
                shape("demo.Base", vec![base.clone(), other.clone()])
                    .resolve()
                    .is_err()
            );
        }
        other.name = Some("google/protobuf/own.proto".into());
        let wire = FileDescriptorSet { file: vec![other] }.encode_to_vec();
        let portable: MessageContract = serde_json::from_value(serde_json::json!({
            "message": "google.protobuf.Value", "descriptor": STANDARD.encode(wire)
        }))
        .unwrap();
        assert!(portable.resolve().is_err());
        for size in MAX_DESCRIPTOR_BYTES - 1..=MAX_DESCRIPTOR_BYTES + 2 {
            assert_eq!(
                decode_bytes(&STANDARD.encode(vec![0; size])).is_ok(),
                size <= MAX_DESCRIPTOR_BYTES
            );
        }
    }

    #[test]
    fn standard_data_roots_work_without_importing_unrelated_metadata() {
        for (_, names) in STANDARD_DATA {
            for name in *names {
                let contract = shape(name, vec![]);
                let pool = contract.resolve().unwrap().parent_pool();
                assert!(
                    pool.get_file_by_name("google/protobuf/descriptor.proto")
                        .is_none()
                );
            }
        }
        assert!(
            shape("google.protobuf.FileOptions", vec![])
                .resolve()
                .is_err()
        );
        let mut base = data_file("UsesOptions", "imports");
        base.dependency
            .push("google/protobuf/descriptor.proto".into());
        let root = shape("imports.UsesOptions", vec![base]);
        assert!(
            root.resolve()
                .unwrap()
                .parent_pool()
                .get_file_by_name("google/protobuf/descriptor.proto")
                .is_some()
        );
    }

    #[test]
    fn business_strings_have_no_implicit_byte_quota() {
        let shape = MessageContract::standard("google.protobuf.StringValue");
        for character in ["x", "\0"] {
            let text = character.repeat(2 * 1024 * 1024);
            let message = shape.parse_json(&json!(text)).unwrap();
            assert!(message.encoded_len() > 1024 * 1024);
            assert_eq!(shape.to_json(&message).unwrap(), json!(text));
            assert!(shape.parse_binary(&message.encode_to_vec()).is_ok());
        }
    }

    #[test]
    fn business_map_keys_and_values_have_no_implicit_byte_quota() {
        let shape = MessageContract::json_value();
        let key = "k".repeat(1024 * 1024);
        let text = "中".repeat(1024 * 1024);
        assert!(
            shape
                .parse_json(&json!({key.clone(): text.clone()}))
                .is_ok()
        );
        assert!(shape.parse_json(&json!({key: text + "中文"})).is_ok());
    }

    #[test]
    fn borrowed_values_keep_validation_and_leave_input_intact() {
        let shape = MessageContract::json_value();
        let value = json!({"nested": [null, true, {"text": "\0\n\\\"中🦀"}, -1.25]});
        let saved = value.clone();
        let message = shape.parse_json(&value).unwrap();
        assert_eq!(shape.to_json(&message).unwrap(), value);
        assert_eq!(value, saved);
        let wide = json!(vec![false; 100_000]);
        let message = shape.parse_json(&wide).unwrap();
        assert_eq!(shape.to_json(&message).unwrap(), wide);
        assert!(shape.parse_binary(&message.encode_to_vec()).is_ok());
        let mut deep = json!(null);
        for _ in 0..MAX_DEPTH + 1 {
            deep = json!([deep]);
        }
        assert!(shape.parse_json(&deep).is_err());
        let integer = MessageContract::standard("google.protobuf.Int64Value");
        assert!(integer.parse_json(&json!(9007199254740992_u64)).is_err());
        assert!(integer.parse_json(&json!(i64::MIN.to_string())).is_ok());
        assert!(
            MessageContract::standard("google.protobuf.Empty")
                .parse_json(&json!({"undeclared": 1}))
                .is_err()
        );
        assert!(
            MessageContract::standard("google.protobuf.DoubleValue")
                .parse_json(&json!("NaN"))
                .is_err()
        );
    }
}
