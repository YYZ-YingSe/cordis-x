//! Intern immutable sources, not bindings. An interface may use a file and its
//! transitive dependencies as separate message contracts. Resolve the largest
//! closures first so a subset need not build the same reflection graph again.
use super::{DescriptorPool, Message, ResolvedMessage, check_schema, data_message, decode_bytes};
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
    roots: Mutex<BTreeMap<Arc<str>, Weak<ResolvedMessage>>>,
    raw: Bytes,
    files: BTreeMap<String, Bytes>,
    imports: BTreeSet<String>,
    pool: OnceLock<Result<DescriptorPool, String>>,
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
        for raw in set.files {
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
            if files.insert(file.name, raw).is_some() {
                return Err("duplicate protobuf filename".into());
            }
        }
        Ok(Self {
            roots: Mutex::new(BTreeMap::new()),
            raw,
            files,
            imports,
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
        check_schema(&pool)?;
        Ok(pool)
    }

    fn pool(&self) -> Result<&DescriptorPool, String> {
        self.pool
            .get_or_init(|| self.build())
            .as_ref()
            .map_err(Clone::clone)
    }

    fn declares(&self, file: &str) -> bool {
        self.files.contains_key(file) || super::STANDARD_DATA.iter().any(|(name, _)| *name == file)
    }

    fn covers(&self, source: &Self) -> bool {
        // A different extension environment can reinterpret exactly the same
        // bytes. Never borrow a pool that adds option or field declarations.
        self.files.len() > source.files.len()
            && !source.files.is_empty()
            && source.imports.is_subset(&self.imports)
            && source
                .files
                .iter()
                .all(|(name, raw)| self.files.get(name) == Some(raw))
            && self.pool.get().is_some_and(|result| {
                result.as_ref().is_ok_and(|pool| {
                    pool.all_extensions()
                        .all(|ext| source.files.contains_key(ext.parent_file().name()))
                })
            })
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

/// Candidates never escape the interface being prepared. The global interner
/// stores only each source's own pool, never a projection from a sibling.
#[derive(Default)]
pub(super) struct Scope {
    owners: Vec<Arc<Schema>>,
}
impl Scope {
    pub(super) fn resolve(
        &mut self,
        source: &Arc<Schema>,
        name: &Arc<str>,
    ) -> Result<Arc<ResolvedMessage>, String> {
        let graph = source.graph()?;
        let mut owner = source;
        if graph.pool.get().is_none() {
            for candidate in &self.owners {
                if candidate.graph()?.covers(graph) {
                    owner = candidate;
                    break;
                }
            }
        }
        let owner = owner.clone();
        let physical = owner.graph()?;
        let pool = physical.pool()?;
        if !self.owners.iter().any(|item| Arc::ptr_eq(item, &owner)) {
            self.owners.push(owner.clone());
        }
        // Roots are scoped to their physical pool. Even a cached root must
        // belong to the caller's own portable file set.
        let mut roots = physical.roots.lock().map_err(|e| e.to_string())?;
        let root = if let Some(root) = roots.get(name).and_then(Weak::upgrade) {
            root
        } else {
            let message = pool
                .get_message_by_name(name)
                .ok_or("unknown protobuf message")?;
            data_message(&message)?;
            let root = Arc::new(ResolvedMessage {
                message,
                plan: OnceLock::new(),
                _owner: owner.clone(),
            });
            roots.insert(name.clone(), Arc::downgrade(&root));
            root
        };
        if !graph.declares(root.message.parent_file().name()) {
            return Err("unknown protobuf message".into());
        }
        Ok(root)
    }
}
