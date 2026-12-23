//! Persistent (hidden from settings UI) playback progress store for audiobooks.
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

const PROGRESS_FILE: &str = "progress.json";

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct BookProgress {
    pub chapter: usize,
    pub pos_sec: f64,
    pub updated_ms: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ProgressStore {
    pub last_book_id: Option<String>,
    pub books: BTreeMap<String, BookProgress>,
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

pub fn apply_pause_rewind(pos_sec: f64, rewind_sec: f64) -> f64 {
    if !pos_sec.is_finite() {
        return 0.0;
    }
    let rw = if rewind_sec.is_finite() {
        rewind_sec.max(0.0)
    } else {
        0.0
    };
    (pos_sec - rw).max(0.0)
}

impl ProgressStore {
    pub fn load(data_dir: &Path) -> Self {
        let path = data_dir.join(PROGRESS_FILE);
        let Ok(raw) = fs::read_to_string(&path) else {
            return Self::default();
        };
        serde_json::from_str::<Self>(&raw).unwrap_or_default()
    }

    pub fn save(&self, data_dir: &Path) {
        let path = data_dir.join(PROGRESS_FILE);
        let tmp = data_dir.join("progress.json.tmp");
        let Ok(body) = serde_json::to_vec_pretty(self) else {
            return;
        };
        if fs::write(&tmp, body).is_ok() {
            let _ = fs::rename(&tmp, &path);
        }
    }

    pub fn set(&mut self, book_id: &str, chapter: usize, pos_sec: f64) {
        let clean_pos = if pos_sec.is_finite() {
            pos_sec.max(0.0)
        } else {
            0.0
        };
        self.last_book_id = Some(book_id.to_string());
        self.books.insert(
            book_id.to_string(),
            BookProgress {
                chapter,
                pos_sec: clean_pos,
                updated_ms: now_ms(),
            },
        );
    }

    pub fn get(&self, book_id: &str) -> Option<&BookProgress> {
        self.books.get(book_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewinds_on_pause_without_going_negative() {
        assert!((apply_pause_rewind(42.5, 5.0) - 37.5).abs() < 1e-6);
        assert!((apply_pause_rewind(3.2, 5.0) - 0.0).abs() < 1e-6);
        assert!((apply_pause_rewind(10.0, 0.0) - 10.0).abs() < 1e-6);
    }

    #[test]
    fn persists_and_loads_progress_atomically() {
        let dir = std::env::temp_dir().join(format!("ab-prog-test-{}", now_ms()));
        let _ = fs::create_dir_all(&dir);
        let mut store = ProgressStore::default();
        store.set("bk-123", 2, 187.4);
        store.save(&dir);

        let loaded = ProgressStore::load(&dir);
        assert_eq!(loaded.last_book_id.as_deref(), Some("bk-123"));
        let bp = loaded.get("bk-123").unwrap();
        assert_eq!(bp.chapter, 2);
        assert!((bp.pos_sec - 187.4).abs() < 1e-6);
        let _ = fs::remove_dir_all(&dir);
    }
}
