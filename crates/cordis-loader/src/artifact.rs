use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{io::Read, path::Path};

/// A code identity, separate from configuration revisions and service contracts.
/// The registered adapter interprets `location` and must verify the exact bytes
/// it prepares. The built-in file helpers never infer identity from mtime.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactRef {
    pub location: String,
    pub sha256: String,
}
impl ArtifactRef {
    pub fn from_bytes(location: impl Into<String>, bytes: &[u8]) -> Self {
        Self {
            location: location.into(),
            sha256: format!("{:x}", Sha256::digest(bytes)),
        }
    }

    /// Inspect a local file to construct a desired reference. Preparation will
    /// read it again and reject changes instead of silently selecting new code.
    pub fn from_file(path: impl AsRef<Path>, max_bytes: usize) -> Result<Self> {
        let path = path.as_ref();
        let location = path
            .to_str()
            .ok_or_else(|| Error::Artifact("artifact path must be UTF-8".into()))?;
        let mut file = bounded_file(location, max_bytes)?;
        let mut hash = Sha256::new();
        let size = std::io::copy(&mut file, &mut hash)
            .map_err(|error| Error::Artifact(format!("{location}: {error}")))?;
        check_size(location, size, max_bytes)?;
        Ok(Self {
            location: location.to_owned(),
            sha256: format!("{:x}", hash.finalize()),
        })
    }

    pub fn validate(&self) -> Result<()> {
        if self.location.trim().is_empty()
            || self.sha256.len() != 64
            || !self
                .sha256
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        {
            return Err(Error::Artifact(
                "artifact requires a location and 64 lowercase SHA-256 digits".into(),
            ));
        }
        Ok(())
    }

    pub fn verify(&self, bytes: &[u8]) -> Result<()> {
        self.validate()?;
        let actual = format!("{:x}", Sha256::digest(bytes));
        if self.sha256 != actual {
            return Err(Error::Artifact(format!(
                "{}: SHA-256 mismatch: expected {}, got {actual}",
                self.location, self.sha256
            )));
        }
        Ok(())
    }

    /// Read once, bound the input, and verify that same buffer. An adapter must
    /// prepare from this buffer, not reopen the mutable path during activation.
    pub fn read_file(&self, max_bytes: usize) -> Result<Vec<u8>> {
        self.validate()?;
        let bytes = read_file(&self.location, max_bytes)?;
        self.verify(&bytes)?;
        Ok(bytes)
    }
}
fn bounded_file(path: &str, max_bytes: usize) -> Result<std::io::Take<std::fs::File>> {
    if max_bytes == 0 {
        return Err(Error::Artifact(
            "artifact size limit must be positive".into(),
        ));
    }
    let file =
        std::fs::File::open(path).map_err(|error| Error::Artifact(format!("{path}: {error}")))?;
    Ok(file.take((max_bytes as u64).saturating_add(1)))
}

fn check_size(path: &str, size: u64, max_bytes: usize) -> Result<()> {
    if size > max_bytes as u64 {
        return Err(Error::Artifact(format!(
            "{path}: artifact exceeds {max_bytes} bytes"
        )));
    }
    Ok(())
}

/// Package validation borrows one member at a time. An anonymous mapping drops
/// the pages with the member, even for large native images. Mapping the source
/// file itself would let concurrent writes affect bytes after verification.
pub(crate) fn read_member(path: &str, max_bytes: usize) -> Result<memmap2::MmapMut> {
    let mut file = bounded_file(path, max_bytes)?;
    let io_error = |e| Error::Artifact(format!("{path}: {e}"));
    let size = file.get_ref().metadata().map_err(io_error)?.len();
    check_size(path, size, max_bytes)?;
    let mut bytes = memmap2::MmapMut::map_anon(size as usize).map_err(io_error)?;
    file.read_exact(&mut bytes).map_err(io_error)?;
    if file.read(&mut [0]).map_err(io_error)? != 0 {
        return Err(Error::Artifact(format!(
            "{path}: package member grew during read"
        )));
    }
    Ok(bytes)
}

fn read_file(path: &str, max_bytes: usize) -> Result<Vec<u8>> {
    let mut file = bounded_file(path, max_bytes)?;
    // A length hint avoids geometric growth for native images. Bound the read
    // independently because the file may grow after metadata was obtained.
    let size = file
        .get_ref()
        .metadata()
        .map_err(|e| Error::Artifact(format!("{path}: {e}")))?
        .len();
    check_size(path, size, max_bytes)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(size as usize)
        .map_err(|e| Error::Artifact(format!("{path}: {e}")))?;
    file.read_to_end(&mut bytes)
        .map_err(|error| Error::Artifact(format!("{path}: {error}")))?;
    check_size(path, bytes.len() as u64, max_bytes)?;
    Ok(bytes)
}
