use crate::{OnlineRow, OnlineStore};
use std::collections::HashMap;
use std::sync::RwLock;
use strata_core::{EntityKey, Result};

/// In-memory online store for tests and local demos.
#[derive(Default)]
pub struct MemoryStore {
    rows: RwLock<HashMap<(String, EntityKey), OnlineRow>>,
}

impl MemoryStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

impl OnlineStore for MemoryStore {
    fn put_latest(&self, group: &str, entity: EntityKey, row: OnlineRow) -> Result<()> {
        let mut rows = self.rows.write().expect("online store lock poisoned");
        let key = (group.to_owned(), entity);
        let newer = rows.get(&key).is_none_or(|old| {
            (row.event_time, row.knowledge_time) >= (old.event_time, old.knowledge_time)
        });
        if newer {
            rows.insert(key, row);
        }
        Ok(())
    }

    fn get(&self, group: &str, entities: &[EntityKey]) -> Result<Vec<Option<OnlineRow>>> {
        let rows = self.rows.read().expect("online store lock poisoned");
        Ok(entities
            .iter()
            .map(|e| rows.get(&(group.to_owned(), *e)).cloned())
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use strata_core::Timestamp;

    fn row(et: i64, v: f64) -> OnlineRow {
        OnlineRow {
            event_time: Timestamp(et),
            knowledge_time: Timestamp(et),
            values: vec![v],
        }
    }

    #[test]
    fn out_of_order_writes_keep_the_newest() {
        let store = MemoryStore::new();
        let e = EntityKey(1);
        store.put_latest("g", e, row(20, 2.0)).unwrap();
        store.put_latest("g", e, row(10, 1.0)).unwrap(); // late, older: ignored
        let got = store.get("g", &[e, EntityKey(2)]).unwrap();
        assert_eq!(got[0].as_ref().unwrap().values, vec![2.0]);
        assert!(got[1].is_none());
    }
}
