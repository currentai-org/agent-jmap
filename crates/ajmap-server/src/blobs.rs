//! Content-addressed SHA-256 filesystem blob store.

use sha2::{Digest, Sha256};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use uuid::Uuid;

/// Errors returned by [`BlobStore`].
#[derive(Debug, thiserror::Error)]
pub enum BlobError {
    #[error("invalid blobId format '{0}' (expected 'sha256:<64 hex chars>')")]
    InvalidBlobId(String),
    #[error("blob not found: {0}")]
    NotFound(String),
    #[error("filesystem I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Content-addressed SHA-256 blob store sharded as `<root>/<aa>/<bb>/<hex>`.
#[derive(Debug, Clone)]
pub struct BlobStore {
    root: PathBuf,
}

impl BlobStore {
    pub fn new(root: impl AsRef<Path>) -> Result<Self, BlobError> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    /// Computes the canonical `sha256:<hex>` blob ID for `bytes`.
    pub fn compute_blob_id(bytes: &[u8]) -> String {
        let mut hasher = Sha256::new();
        hasher.update(bytes);
        let digest = hasher.finalize();
        format!("sha256:{}", hex::encode(digest))
    }

    /// Stores `bytes` content-addressed by SHA-256. Idempotent and deduplicated.
    pub fn put(&self, bytes: &[u8]) -> Result<(String, u64), BlobError> {
        let blob_id = Self::compute_blob_id(bytes);
        let path = self.blob_path(&blob_id)?;
        let size = bytes.len() as u64;

        if path.exists() {
            return Ok((blob_id, size));
        }

        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        // Write atomically via a temporary sibling file and rename.
        let tmp_name = format!(".tmp-{}", Uuid::new_v4());
        let tmp_path = path.with_file_name(tmp_name);
        {
            let mut f = fs::File::create(&tmp_path)?;
            f.write_all(bytes)?;
            f.sync_all()?;
        }

        match fs::rename(&tmp_path, &path) {
            Ok(()) => Ok((blob_id, size)),
            Err(e) => {
                let _ = fs::remove_file(&tmp_path);
                if path.exists() {
                    Ok((blob_id, size))
                } else {
                    Err(BlobError::Io(e))
                }
            }
        }
    }

    /// Reads the raw bytes for `blob_id`.
    pub fn get(&self, blob_id: &str) -> Result<Vec<u8>, BlobError> {
        let path = self.blob_path(blob_id)?;
        if !path.exists() {
            return Err(BlobError::NotFound(blob_id.to_string()));
        }
        Ok(fs::read(path)?)
    }

    fn blob_path(&self, blob_id: &str) -> Result<PathBuf, BlobError> {
        let hex_digest = blob_id
            .strip_prefix("sha256:")
            .ok_or_else(|| BlobError::InvalidBlobId(blob_id.to_string()))?;

        if hex_digest.len() != 64
            || !hex_digest
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(BlobError::InvalidBlobId(blob_id.to_string()));
        }

        Ok(self
            .root
            .join(&hex_digest[0..2])
            .join(&hex_digest[2..4])
            .join(hex_digest))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deduplicates_identical_blobs_and_rejects_traversal() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlobStore::new(dir.path()).unwrap();

        let payload = b"git-bundle-v2-sample-payload";
        let (id1, size1) = store.put(payload).unwrap();
        let (id2, size2) = store.put(payload).unwrap();
        assert_eq!(id1, id2);
        assert_eq!(size1, payload.len() as u64);
        assert_eq!(size1, size2);
        assert!(id1.starts_with("sha256:"));
        assert_eq!(store.get(&id1).unwrap(), payload);

        assert!(matches!(
            store.get("sha256:../../etc/passwd"),
            Err(BlobError::InvalidBlobId(_))
        ));
    }
}
