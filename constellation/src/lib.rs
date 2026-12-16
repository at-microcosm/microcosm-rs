pub mod consumer;
pub mod server;
pub mod storage;

use microcosm_links::CollectedLink;
use serde::{Deserialize, Serialize};
use std::convert::From;

#[cfg(not(target_pointer_width = "64"))]
compile_error!("constellation needs a 64-bit platform. if you're trying to run on a small machine i want to know about it though!");

#[derive(Debug, PartialEq)]
pub enum ActionableEvent {
    CreateLinks {
        record_id: RecordId,
        links: Vec<CollectedLink>,
    },
    UpdateLinks {
        record_id: RecordId,
        new_links: Vec<CollectedLink>,
    },
    DeleteRecord(RecordId),
    ActivateAccount(Did),
    DeactivateAccount(Did),
    DeleteAccount(Did),
}

#[derive(Debug, PartialEq, Eq, Hash, Clone, Serialize, Deserialize)]
pub struct Did(pub String);

impl<T: Into<String>> From<T> for Did {
    fn from(s: T) -> Self {
        Self(s.into())
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct RecordId {
    pub did: Did,
    pub collection: String,
    pub rkey: String,
}

impl RecordId {
    pub fn did(&self) -> Did {
        self.did.clone()
    }
    pub fn collection(&self) -> String {
        self.collection.clone()
    }
    pub fn rkey(&self) -> String {
        self.rkey.clone()
    }
    pub fn uri(&self) -> String {
        let RecordId {
            did: Did(did),
            collection,
            rkey,
        } = self;
        format!("at://{did}/{collection}/{rkey}")
    }
}

#[derive(Debug, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ManyToManyItem {
    link_record: RecordId,
    other_subject: String,
}

/// maybe the worst type in this repo, and there are some bad types
#[derive(Debug, Serialize, PartialEq)]
pub struct CountsByCount {
    pub records: u64,
    pub distinct_dids: u64,
}
