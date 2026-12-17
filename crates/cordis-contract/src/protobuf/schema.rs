//! File membership is local to a portable contract. During interface preparation
//! compatible contracts can share a single immutable reflection index.
use super::{DescriptorPool, Message, ResolvedMessage, check_schema, data_message, decode_bytes};
use base64::Engine;
use prost::bytes::Bytes;
use serde::{Deserialize, Deserializer, Serializer};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, OnceLock, Weak},
};

// Read only the file boundaries and imports. Keep original file bytes, including
// unknown custom options, for both comparison and prost-reflect's single decode.
#[derive(Message)]
struct FileSet {
    #[prost(bytes = "bytes", repeated, tag = "1")]
    files: Vec<Bytes>,
}
#[derive(Message)]
struct Imports {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, repeated, tag = "3")]
    dependencies: Vec<String>,
}

static SOURCES: Mutex<BTreeMap<Arc<str>, Weak<Schema>>> = Mutex::new(BTreeMap::new());

#[derive(Debug)]
pub(super) struct Schema {
    key: Arc<str>,
    graph: OnceLock<Result<Graph, String>>,
}

#[derive(Debug)]
struct Graph {
    // Membership proves this source declared a valid data root. Only the
    // source's own physical pool may supply a descriptor for standalone use.
    roots: Mutex<BTreeMap<Arc<str>, Weak<ResolvedMessage>>>,
    raw: Bytes,
    files: BTreeMap<String, (usize, Bytes)>,
    imports: BTreeSet<String>,
    declarations: OnceLock<Result<Declarations, String>>,
    pool: OnceLock<Result<DescriptorPool, String>>,
}

/// Admission needs names, declaring files and extension visibility. Keep
/// these facts independent of prost-reflect's dynamic type and option tables.
#[derive(Debug)]
struct Declarations {
    files: Box<[Box<str>]>,
    messages: BTreeMap<Box<str>, usize>,
    extensions: BTreeSet<usize>,
}

impl Declarations {
    fn inspect(pool: &DescriptorPool) -> Result<Self, String> {
        check_schema(pool)?;
        Ok(Self {
            files: pool.files().map(|file| file.name().into()).collect(),
            messages: pool
                .all_messages()
                .map(|m| (m.full_name().into(), m.parent_file().index()))
                .collect(),
            extensions: pool
                .all_extensions()
                .map(|ext| ext.parent_file().index())
                .collect(),
        })
    }
}

impl Drop for Schema {
    fn drop(&mut self) {
        // A simultaneous reload may already have replaced the expired entry.
        let mut sources = SOURCES.lock().unwrap_or_else(|e| e.into_inner());
        if sources
            .get(&self.key)
            .is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self))
        {
            sources.remove(&self.key);
        }
    }
}

pub(super) fn serialize<S: Serializer>(source: &Schema, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&source.key)
}

pub(super) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Arc<Schema>, D::Error> {
    Ok(Schema::intern(&String::deserialize(deserializer)?))
}

impl Schema {
    pub(super) fn intern(encoded: &str) -> Arc<Self> {
        let mut sources = SOURCES.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(source) = sources.get(encoded).and_then(Weak::upgrade) {
            return source;
        }
        let source = Arc::new(Self {
            key: encoded.into(),
            graph: OnceLock::new(),
        });
        sources.insert(source.key.clone(), Arc::downgrade(&source));
        source
    }

    pub(super) fn encoded(&self) -> &str {
        &self.key
    }

    pub(super) fn has_root(&self, name: &str) -> Result<bool, String> {
        let roots = self.graph()?.roots.lock().map_err(|e| e.to_string())?;
        Ok(roots.contains_key(name))
    }

    pub(super) fn reflect(&self, name: &str) -> Result<super::MessageDescriptor, String> {
        let graph = self.graph()?;
        graph
            .pool
            .get_or_init(|| graph.build())
            .as_ref()
            .map_err(Clone::clone)?
            .get_message_by_name(name)
            .ok_or_else(|| "unknown protobuf message".into())
    }

    #[cfg(test)]
    pub(super) fn has_pool(&self) -> bool {
        self.graph().unwrap().pool.get().is_some()
    }

    fn graph(&self) -> Result<&Graph, String> {
        self.graph
            .get_or_init(|| Graph::decode(&self.key))
            .as_ref()
            .map_err(Clone::clone)
    }
}

impl Graph {
    fn decode(encoded: &str) -> Result<Self, String> {
        let raw = Bytes::from(decode_bytes(encoded)?);
        let set = FileSet::decode(raw.clone()).map_err(|e| e.to_string())?;
        let mut files = BTreeMap::new();
        let mut imports = BTreeSet::new();
        for (index, raw) in set.files.into_iter().enumerate() {
            let file = Imports::decode(raw.clone()).map_err(|e| e.to_string())?;
            if file.name.is_empty() || file.name.starts_with("google/protobuf/") {
                return Err("missing or reserved protobuf filename".into());
            }
            for dependency in file.dependencies {
                if dependency.starts_with("google/protobuf/") {
                    imports.insert(dependency);
                } else if !files.contains_key(&dependency) {
                    return Err(format!(
                        "missing or out-of-order protobuf dependency {dependency}"
                    ));
                }
            }
            if files.insert(file.name, (index, raw)).is_some() {
                return Err("duplicate protobuf filename".into());
            }
        }
        Ok(Self {
            roots: Mutex::new(BTreeMap::new()),
            raw,
            files,
            imports,
            declarations: OnceLock::new(),
            pool: OnceLock::new(),
        })
    }

    fn build(&self) -> Result<DescriptorPool, String> {
        let standard = DescriptorPool::global();
        let mut pool = DescriptorPool::new();
        // Standard roots are legal even when a compact set contains no imports.
        for file in super::STANDARD_DATA
            .iter()
            .map(|(file, _)| *file)
            .chain(self.imports.iter().map(String::as_str))
        {
            import(&mut pool, &standard, file)?;
        }
        pool.decode_file_descriptor_set(self.raw.clone())
            .map_err(|e| e.to_string())?;
        Ok(pool)
    }

    // Check each immutable graph once, including graphs used only by generated
    // bindings. A direct request for reflection keeps this first decoded pool.
    fn declarations(&self, reflect: bool) -> Result<&Declarations, String> {
        self.declarations
            .get_or_init(|| {
                let pool = self.build()?;
                let declarations = Declarations::inspect(&pool)?;
                if reflect {
                    let _ = self.pool.set(Ok(pool));
                }
                Ok(declarations)
            })
            .as_ref()
            .map_err(Clone::clone)
    }

    fn declares(&self, file: &str) -> bool {
        self.files.contains_key(file) || super::STANDARD_DATA.iter().any(|(name, _)| *name == file)
    }
}

fn import(pool: &mut DescriptorPool, standard: &DescriptorPool, name: &str) -> Result<(), String> {
    if pool.get_file_by_name(name).is_some() {
        return Ok(());
    }
    let file = standard
        .get_file_by_name(name)
        .ok_or_else(|| format!("unknown standard protobuf file {name}"))?;
    for dependency in file.dependencies() {
        import(pool, standard, dependency.name())?;
    }
    pool.add_file_descriptor_proto(file.file_descriptor_proto().clone())
        .map_err(|e| e.to_string())
}

/// Group only sources of this interface. Standalone resolution always selects
/// the exact source. The weak source index can share an identical union between
/// repeated preparations without keeping any interface alive.
#[derive(Default)]
pub(super) struct Scope {
    owners: BTreeMap<Arc<str>, Arc<Schema>>,
}

impl Scope {
    pub(super) fn prepare(messages: &[(&super::MessageContract, String)]) -> Self {
        let mut groups = BTreeMap::<_, BTreeMap<_, _>>::new();
        for (shape, _) in messages {
            let source = &shape.descriptor;
            // Resolve reports invalid inputs at the original method/path.
            if shape.resolved.get().is_none()
                && let Ok(graph) = source.graph()
                && !graph.files.is_empty()
            {
                groups
                    .entry(&graph.imports)
                    .or_default()
                    .insert(&source.key, source);
            }
        }
        let mut scope = Self::default();
        for group in groups.values() {
            scope.partition(&group.values().copied().collect::<Vec<_>>());
        }
        scope
    }

    fn partition(&mut self, sources: &[&Arc<Schema>]) {
        if sources.len() < 2 {
            return;
        }
        if let Some(owner) = Self::combine(sources) {
            for source in sources {
                self.owners.insert(source.key.clone(), owner.clone());
            }
        } else {
            // Legal contracts can have colliding types or exceed the limits
            // together. Keep those namespaces separate. A singleton goes
            // through the same source resolver and reports its own errors.
            let (left, right) = sources.split_at(sources.len() / 2);
            self.partition(left);
            self.partition(right);
        }
    }

    fn combine(sources: &[&Arc<Schema>]) -> Option<Arc<Schema>> {
        let mut seen = BTreeMap::new();
        let mut files = Vec::new();
        let mut size = 0;
        for source in sources {
            let graph = source.graph().ok()?;
            let mut additions = Vec::new();
            for (name, (position, bytes)) in &graph.files {
                if let Some(previous) = seen.insert(name, bytes) {
                    if previous != bytes {
                        return None;
                    }
                } else {
                    size += bytes.len();
                    if size > super::MAX_DESCRIPTOR_BYTES {
                        return None;
                    }
                    additions.push((*position, bytes));
                }
            }
            // Each source already passed its own dependency-order check.
            additions.sort_unstable_by_key(|entry| entry.0);
            files.extend(additions.into_iter().map(|(_, file)| file.clone()));
        }
        let owner = if let Some(source) = sources.iter().find(|s| {
            s.graph()
                .is_ok_and(|graph| graph.files.len() == files.len())
        }) {
            Arc::clone(source)
        } else {
            let union = FileSet { files };
            if union.encoded_len() > super::MAX_DESCRIPTOR_BYTES {
                return None;
            }
            Schema::intern(&super::STANDARD.encode(union.encode_to_vec()))
        };
        let declarations = owner.graph().ok()?.declarations(false).ok()?;
        // New extensions can reinterpret unknown fields, even on identical
        // messages. Every extension's defining file must occur in every source.
        for &index in &declarations.extensions {
            let file = declarations.files[index].as_ref();
            if sources
                .iter()
                .any(|s| !s.graph().is_ok_and(|g| g.files.contains_key(file)))
            {
                return None;
            }
        }
        Some(owner)
    }

    pub(super) fn resolve(
        &self,
        source: &Arc<Schema>,
        name: &Arc<str>,
        reflect: bool,
    ) -> Result<Arc<ResolvedMessage>, String> {
        let graph = source.graph()?;
        let owner = self.owners.get(&source.key).unwrap_or(source);
        let physical = owner.graph()?;
        let declarations = physical.declarations(reflect)?;
        let canonical = name.strip_prefix('.').unwrap_or(name);
        let &file = declarations
            .messages
            .get(canonical)
            .ok_or("unknown protobuf message")?;
        data_message(canonical)?;
        if !graph.declares(&declarations.files[file]) {
            return Err("unknown protobuf message".into());
        }
        let mut roots = physical.roots.lock().map_err(|e| e.to_string())?;
        let root = if let Some(root) = roots.get(name).and_then(Weak::upgrade) {
            root
        } else {
            let root = Arc::new(ResolvedMessage {
                message: OnceLock::new(),
                plan: OnceLock::new(),
                owner: owner.clone(),
            });
            roots.insert(name.clone(), Arc::downgrade(&root));
            root
        };
        drop(roots);
        if !Arc::ptr_eq(source, owner) {
            // Generated method signatures and codec shapes can both be fresh
            // copies. Record the successful lookup without exposing the union
            // to either copy or keeping the enclosing interface alive.
            graph
                .roots
                .lock()
                .map_err(|e| e.to_string())?
                .entry(name.clone())
                .or_default();
        }
        Ok(root)
    }
}
