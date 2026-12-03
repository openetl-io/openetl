//! Records the engine can't take. Each stream's are kept per epoch as JSON
//! lines in `{g}/{N}/{stream}/part-{k:05}.jsonl` below the job's quarantine
//! URL, from the attempt's lane k, counted from 0, with the stream's name
//! one segment, percent-encoded as staging's; and the epoch's checkpoint
//! lists the files with their rows by cause.
//!
//! Each line is an object: `stream`; `code`, the cause's code
//! ([`openetl_normalize::Code`]); `column`, where one column caused it;
//! `notHeld`, where the stream holds cells, why this record's value wasn't
//! held ([`openetl_normalize::NotHeld`]); `reason`, a sentence; and
//! `record`, the record as received as a JSON string: a raw record's text,
//! or a typed one rendered as a JSON object. `record` holds values, and so
//! can a `statement` reason, which is the evaluation's message; no other
//! field does. None of it leaves the data plane: the checkpoint's causes
//! carry only codes, columns and notHeld.

use std::sync::Arc;

use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use openetl_proto::connector::v1::ErrorCode;

use crate::error::JobError;
use crate::store::Location;

#[derive(Debug)]
pub struct Quarantine {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    /// The URL that prefix is at.
    base: String,
}

impl Quarantine {
    /// Opens location as store::Location does.
    pub fn open(location: &str) -> Result<Self, JobError> {
        let l = Location::open(location, "quarantine URL")?;
        Ok(Self {
            store: l.store,
            prefix: l.prefix,
            base: l.base,
        })
    }

    /// The same store, with files below `dir` of this one's.
    pub fn below(&self, dir: &str) -> Self {
        Self {
            store: self.store.clone(),
            prefix: Path::from_iter(self.prefix.parts().chain(Path::from(dir).parts())),
            base: format!("{}/{dir}", self.base.trim_end_matches('/')),
        }
    }

    /// Writes one stream's lines for an epoch, and returns the file's URL.
    pub async fn put(
        &self,
        generation: u64,
        epoch: u64,
        stream: &str,
        lane: usize,
        lines: Vec<u8>,
    ) -> Result<String, JobError> {
        let rel = Path::from_iter([
            generation.to_string(),
            epoch.to_string(),
            stream.to_owned(),
            format!("part-{lane:05}.jsonl"),
        ]);
        let path = Path::from_iter(self.prefix.parts().chain(rel.parts()));
        self.store
            .put(&path, PutPayload::from(lines))
            .await
            .map_err(|e| JobError::new(ErrorCode::Transient, format!("quarantine {path}: {e}")))?;
        Ok(format!("{}/{rel}", self.base.trim_end_matches('/')))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn keeps_lines_per_stream_and_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let q = Quarantine::open(&format!("file://{}/q", dir.path().display())).unwrap();
        let url = q.put(2, 7, "a/b", 0, b"{}\n".to_vec()).await.unwrap();
        assert!(url.ends_with("/q/2/7/a%2Fb/part-00000.jsonl"), "{url}");
        let url = q.put(2, 7, "a/b", 3, b"{}\n".to_vec()).await.unwrap();
        assert!(url.ends_with("/q/2/7/a%2Fb/part-00003.jsonl"), "{url}");
        let file = dir.path().join("q/2/7/a%2Fb/part-00000.jsonl");
        assert_eq!(std::fs::read(file).unwrap(), b"{}\n");
        let url = q
            .below("_outputs")
            .put(2, 7, "c", 0, b"{}\n".to_vec())
            .await
            .unwrap();
        assert!(url.ends_with("/q/_outputs/2/7/c/part-00000.jsonl"), "{url}");
        assert!(
            dir.path()
                .join("q/_outputs/2/7/c/part-00000.jsonl")
                .exists()
        );

        // A stream named as another's file on a lane is a directory of its own.
        let a1 = q.put(2, 7, "a", 1, b"1\n".to_vec()).await.unwrap();
        let a_dot_1 = q.put(2, 7, "a.1", 0, b"2\n".to_vec()).await.unwrap();
        assert!(a1.ends_with("/2/7/a/part-00001.jsonl"), "{a1}");
        assert!(a_dot_1.ends_with("/2/7/a.1/part-00000.jsonl"), "{a_dot_1}");
    }

    /// The vectors in testdata/object_keys.json, which internal/checkpoint
    /// asserts too: each stream's name as one segment of a key, and the
    /// paths the engine writes with it.
    #[tokio::test]
    async fn names_streams_as_the_shared_vectors_do() {
        let doc: serde_json::Value =
            serde_json::from_str(include_str!("../testdata/object_keys.json")).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let q = Quarantine::open(&format!("file://{}/q", dir.path().display())).unwrap();
        for v in doc["streams"].as_array().unwrap() {
            let stream = v["stream"].as_str().unwrap();
            let segment = v["segment"].as_str().unwrap();
            assert_eq!(
                object_store::path::PathPart::from(stream).as_ref(),
                segment,
                "{stream:?}"
            );
            let quarantine = v["quarantine"].as_str().unwrap();
            let url = q.put(3, 17, stream, 2, Vec::new()).await.unwrap();
            assert_eq!(
                url.strip_prefix(&q.base).map(|u| u.trim_start_matches('/')),
                Some(quarantine),
                "{stream:?}"
            );
            let local = dir.path().join("q").join(quarantine);
            assert!(
                local.is_file(),
                "{stream:?}: no file at {}",
                local.display()
            );
        }
    }

    #[test]
    fn rejects_other_locations() {
        for bad in [
            "relative/path",
            "ftp://bucket/p",
            "s3:///p",
            "gs:///p",
            "azblob:///p",
        ] {
            assert!(Quarantine::open(bad).is_err(), "{bad}");
        }
    }
}
