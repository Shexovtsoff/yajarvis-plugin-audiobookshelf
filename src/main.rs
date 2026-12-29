//! Потоковые аудиокниги из Audiobookshelf для YaJarvis (`api: 2`, `music.pcm` + ALSA/`mini1-pcm`).
//! Загружает библиотеку, обложки, главы и синхронизирует прогресс прослушивания с сервером,
//! применяя настраиваемый умный возврат после паузы.
mod abs;
mod http_source;
mod player;
mod progress;

use abs::{AbsBook, AbsChapter, AbsConfig, AbsTrack};
use jarvis_plugin_sdk::{
    Map, Plugin, Response, Value, json,
    process::{HostLink, serve_rpc},
};
use player::PlayOutcome;
use progress::{ProgressStore, apply_pause_rewind};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::task::JoinHandle;

const LOCAL_SAVE_EVERY: Duration = Duration::from_secs(5);
const SERVER_SYNC_EVERY: Duration = Duration::from_secs(15);
const DEFAULT_SEEK_STEP_SEC: f64 = 30.0;
const MAX_CACHED_COVERS: usize = 48;
const BOOK_ORDER_FILE: &str = "book_order.json";
const LIBRARY_RETRY_DELAYS_SEC: &[u64] = &[2, 5, 10, 20, 30];

fn library_retry_delay(attempt: usize) -> Duration {
    let idx = attempt.saturating_sub(1).min(LIBRARY_RETRY_DELAYS_SEC.len() - 1);
    Duration::from_secs(LIBRARY_RETRY_DELAYS_SEC[idx])
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Idle,
    Playing,
    Paused,
}

struct State {
    config: Option<AbsConfig>,
    library_name: String,
    books: Vec<AbsBook>,
    chapters_cache: HashMap<String, Vec<AbsChapter>>,
    cover_cache: HashMap<String, String>,
    server_progress: HashMap<String, (f64, bool)>,
    progress: ProgressStore,
    current_book_id: Option<String>,
    session_id: Option<String>,
    tracks: Vec<AbsTrack>,
    current_track_idx: usize,
    pos: f64, // global position in book (seconds)
    dur: f64, // total book duration (seconds)
    phase: Phase,
    error: String,
    generation: u64,
    library_gen: u64,
    cancel: Option<Arc<AtomicBool>>,
    seek_req: Option<Arc<Mutex<Option<f64>>>>,
    task: Option<JoinHandle<()>>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            config: None,
            library_name: String::new(),
            books: Vec::new(),
            chapters_cache: HashMap::new(),
            cover_cache: HashMap::new(),
            server_progress: HashMap::new(),
            progress: ProgressStore::default(),
            current_book_id: None,
            session_id: None,
            tracks: Vec::new(),
            current_track_idx: 0,
            pos: 0.0,
            dur: 0.0,
            phase: Phase::Idle,
            error: String::new(),
            generation: 0,
            library_gen: 0,
            cancel: None,
            seek_req: None,
            task: None,
        }
    }
}

fn norm(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut prev_space = true;
    for ch in raw.chars() {
        for lc in ch.to_lowercase() {
            let mapped = if lc == 'ё' { 'е' } else { lc };
            if mapped.is_alphanumeric() {
                out.push(mapped);
                prev_space = false;
            } else if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        }
    }
    out.trim().to_string()
}

fn parse_num(settings: &Map<String, Value>, key: &str, min: f64, max: f64, default: f64) -> f64 {
    settings
        .get(key)
        .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.trim().parse().ok())))
        .filter(|n| n.is_finite())
        .map(|n| n.clamp(min, max))
        .unwrap_or(default)
}

fn config_from_settings(settings: &Map<String, Value>) -> Option<AbsConfig> {
    let url = settings.get("abs_url").and_then(Value::as_str).unwrap_or("");
    let tok = settings.get("abs_token").and_then(Value::as_str).unwrap_or("");
    let lib = settings.get("abs_library").and_then(Value::as_str).unwrap_or("");
    AbsConfig::from_settings(url, tok, lib)
}

fn empty_track() -> Value {
    json!({
        "ID": "",
        "Title": "",
        "Author": "",
        "Album": "",
        "Duration": 0,
        "Art": "",
        "Url": ""
    })
}

fn book_progress_label(st: &State, book: &AbsBook) -> Option<String> {
    let is_cur = st.phase != Phase::Idle && st.current_book_id.as_deref() == Some(book.id.as_str());
    let (server_pos, finished) = st.server_progress.get(&book.id).copied().unwrap_or((0.0, false));
    let local_pos = st.progress.get(&book.id).map_or(0.0, |p| p.pos_sec);
    let pos = if is_cur {
        st.pos.max(0.0)
    } else {
        server_pos.max(local_pos)
    };
    let dur = if is_cur { st.dur.max(book.duration) } else { book.duration };
    abs::format_progress_pct(pos, dur, finished && !is_cur)
}

fn author_with_progress(book: &AbsBook, pct: Option<&str>) -> String {
    match pct {
        Some(p) if !p.is_empty() => format!("{} · {p}", book.display_author()),
        _ => book.display_author(),
    }
}

fn book_art(st: &State, book: &AbsBook) -> String {
    st.cover_cache
        .get(&book.id)
        .cloned()
        .unwrap_or_default()
}

fn book_to_track(
    book: &AbsBook,
    track_title: Option<&str>,
    dur_sec: f64,
    link: &str,
    pct: Option<&str>,
    art: &str,
) -> Value {
    let title = match track_title {
        Some(t) if !t.is_empty() && t != book.title => format!("{} — {t}", book.title),
        _ => book.title.clone(),
    };
    json!({
        "ID": book.id,
        "Title": title,
        "Author": author_with_progress(book, pct),
        "Album": book.title,
        "Duration": dur_sec.max(0.0).round() as i64,
        "Art": art,
        "Url": link
    })
}

fn chapter_to_track(book: &AbsBook, ch: &AbsChapter, link: &str, art: &str) -> Value {
    json!({
        "ID": format!("{}#t={}", book.id, ch.start.round() as i64),
        "Title": ch.title,
        "Author": book.display_author(),
        "Album": book.title,
        "Duration": ch.duration().round() as i64,
        "Art": art,
        "Url": link
    })
}

fn parse_book_target(raw_id: &str) -> (&str, Option<f64>) {
    if let Some((bid, rest)) = raw_id.split_once("#t=") {
        let sec = rest.parse::<f64>().ok().filter(|n| n.is_finite() && *n >= 0.0);
        return (bid, sec);
    }
    (raw_id, None)
}

fn is_generic_book_query(raw: &str) -> bool {
    let q = norm(raw);
    q.is_empty()
        || matches!(
            q.as_str(),
            "книга"
                | "книгу"
                | "аудиокнига"
                | "аудиокнигу"
                | "аудиокниги"
                | "audiobookshelf"
                | "аудио букшелф"
                | "букшелф"
                | "последняя книга"
                | "продолжи"
        )
}

fn find_book(books: &[AbsBook], query: &str) -> Option<AbsBook> {
    let q = norm(query);
    if q.is_empty() || books.is_empty() {
        return None;
    }
    for b in books {
        if norm(&b.title) == q {
            return Some(b.clone());
        }
    }
    let skip = ["аудиокнига", "аудиокнигу", "книга", "книгу", "включи", "поставь", "продолжи"];
    let tokens: Vec<&str> = q.split_whitespace().filter(|w| !skip.contains(w)).collect();
    let mut best: Option<(AbsBook, i32)> = None;
    for b in books {
        let tn = norm(&b.title);
        let an = norm(&b.author);
        let nn = norm(&b.narrator);
        let mut score = 0;
        if !tn.is_empty() && (tn.contains(&q) || q.contains(&tn)) {
            score = score.max(70);
        }
        if !an.is_empty() && an.contains(&q) {
            score = score.max(50);
        }
        if !nn.is_empty() && nn.contains(&q) {
            score = score.max(40);
        }
        let hay = format!("{tn} {an} {nn}");
        let hits = tokens.iter().filter(|t| hay.contains(**t)).count() as i32;
        if hits > 0 {
            score = score.max(20 + hits * 15);
        }
        if score > best.as_ref().map_or(0, |x| x.1) {
            best = Some((b.clone(), score));
        }
    }
    best.map(|(b, _)| b)
}

fn parse_seek_delta(q: &str) -> Option<f64> {
    if !q.contains("перемотай") && !q.contains("отмотай") {
        return None;
    }
    let back = q.contains("назад");
    let words: Vec<&str> = q.split_whitespace().collect();
    let num = words
        .iter()
        .find_map(|w| w.parse::<f64>().ok())
        .unwrap_or(DEFAULT_SEEK_STEP_SEC);
    let secs = if q.contains("час") {
        num * 3600.0
    } else if q.contains("минут") {
        num * 60.0
    } else {
        num
    };
    Some(if back { -secs } else { secs })
}

fn build_remote_state(st: &State) -> Value {
    let active = st.phase != Phase::Idle;
    let current = st
        .current_book_id
        .as_deref()
        .and_then(|id| st.books.iter().find(|b| b.id == id));
    let tr_title = if st.tracks.len() > 1 {
        st.tracks.get(st.current_track_idx).map(|t| t.title.as_str())
    } else {
        None
    };
    let status = match (st.phase, current) {
        (Phase::Playing, Some(cur)) => format!("Играет «{}»", cur.title),
        (Phase::Paused, Some(cur)) => format!("На паузе «{}»", cur.title),
        _ if !st.error.is_empty() => st.error.clone(),
        _ => "Сейчас ничего не играет".into(),
    };
    let cur = if active {
        current
            .map(|b| {
                let link = st
                    .config
                    .as_ref()
                    .map(|c| format!("{}/item/{}", c.base_url, b.id))
                    .unwrap_or_default();
                let pct = book_progress_label(st, b);
                let art = book_art(st, b);
                book_to_track(b, tr_title, st.dur.max(b.duration), &link, pct.as_deref(), &art)
            })
            .unwrap_or_else(empty_track)
    } else {
        empty_track()
    };
    json!({
        "playing": st.phase == Phase::Playing,
        "active": active,
        "paused": st.phase == Phase::Paused,
        "mixed": true,
        "proposal": false,
        "personal_search": false,
        "repeat": false,
        "cur": cur,
        "pos": if active { (st.pos * 10.0).round() / 10.0 } else { 0.0 },
        "status": status
    })
}

fn load_book_order(data_dir: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(data_dir.join(BOOK_ORDER_FILE))
        .ok()
        .and_then(|raw| serde_json::from_str::<Vec<String>>(&raw).ok())
        .unwrap_or_default()
}

fn save_book_order(data_dir: &std::path::Path, ids: &[String]) {
    if let Ok(raw) = serde_json::to_string_pretty(ids) {
        let _ = std::fs::write(data_dir.join(BOOK_ORDER_FILE), raw);
    }
}

fn apply_saved_book_order(books: Vec<AbsBook>, saved_ids: &[String]) -> Vec<AbsBook> {
    if saved_ids.is_empty() || books.len() < 2 {
        return books;
    }
    let mut remaining = books;
    let mut ordered = Vec::with_capacity(remaining.len());
    for id in saved_ids {
        if let Some(pos) = remaining.iter().position(|b| b.id == *id) {
            ordered.push(remaining.remove(pos));
        }
    }
    ordered.extend(remaining);
    ordered
}

fn showing_chapters(st: &State) -> bool {
    st.phase != Phase::Idle
        && st
            .current_book_id
            .as_deref()
            .and_then(|id| st.chapters_cache.get(id))
            .is_some_and(|chs| chs.len() > 1)
}

fn visible_book_indices(books: &[AbsBook], current_book_id: Option<&str>, active: bool) -> Vec<usize> {
    books
        .iter()
        .enumerate()
        .filter(|(_, b)| !active || Some(b.id.as_str()) != current_book_id)
        .map(|(i, _)| i)
        .collect()
}

fn reorder_visible_books(
    books: &mut [AbsBook],
    current_book_id: Option<&str>,
    active: bool,
    index: usize,
    to: usize,
    expected: &str,
    target: &str,
) -> Result<bool, String> {
    let slots = visible_book_indices(books, current_book_id, active);
    if slots.is_empty() {
        return Err("Очередь пуста.".into());
    }
    let (Some(&from_slot), Some(&to_slot)) = (slots.get(index), slots.get(to)) else {
        return Err("Неверная позиция в очереди.".into());
    };
    if books[from_slot].id != expected || books[to_slot].id != target {
        return Err("Очередь уже изменилась.".into());
    }
    if index == to {
        return Ok(false);
    }
    let mut visible: Vec<AbsBook> = slots.iter().map(|&i| books[i].clone()).collect();
    let moved = visible.remove(index);
    visible.insert(to, moved);
    for (slot, book) in slots.into_iter().zip(visible.into_iter()) {
        books[slot] = book;
    }
    Ok(true)
}

fn resolve_queue_target(
    st: &State,
    index: usize,
    expected: Option<&str>,
) -> Result<(AbsBook, Option<f64>, Option<String>), String> {
    if showing_chapters(st)
        && let Some(cur_id) = st.current_book_id.as_deref()
        && let Some(book) = st.books.iter().find(|b| b.id == cur_id)
        && let Some(chs) = st.chapters_cache.get(cur_id)
    {
        let remaining: Vec<&AbsChapter> = chs.iter().filter(|c| c.start > st.pos + 2.0).collect();
        let Some(&ch) = remaining.get(index) else {
            return Err("Неверный номер главы в очереди.".into());
        };
        let wire_id = format!("{}#t={}", book.id, ch.start.round() as i64);
        if let Some(exp) = expected
            && !exp.is_empty()
            && exp != wire_id
        {
            return Err("Очередь уже изменилась.".into());
        }
        return Ok((book.clone(), Some(ch.start), Some(ch.title.clone())));
    }
    let active = st.phase != Phase::Idle;
    let slots = visible_book_indices(&st.books, st.current_book_id.as_deref(), active);
    let Some(&slot) = slots.get(index) else {
        return Err("Неверная позиция в очереди.".into());
    };
    let book = &st.books[slot];
    if let Some(exp) = expected
        && !exp.is_empty()
        && exp != book.id
    {
        return Err("Очередь уже изменилась.".into());
    }
    Ok((book.clone(), None, None))
}

fn build_snapshot(st: &State) -> Value {
    let active = st.phase != Phase::Idle;
    let current = st
        .current_book_id
        .as_deref()
        .and_then(|id| st.books.iter().find(|b| b.id == id));
    let tr_title = if st.tracks.len() > 1 {
        st.tracks.get(st.current_track_idx).map(|t| t.title.as_str())
    } else {
        None
    };
    let book_link = |b: &AbsBook| {
        st.config
            .as_ref()
            .map(|c| format!("{}/item/{}", c.base_url, b.id))
            .unwrap_or_default()
    };
    let track = if active {
        current
            .map(|b| {
                let pct = book_progress_label(st, b);
                let art = book_art(st, b);
                book_to_track(b, tr_title, st.dur.max(b.duration), &book_link(b), pct.as_deref(), &art)
            })
            .unwrap_or_else(empty_track)
    } else {
        empty_track()
    };
    let in_chapters = showing_chapters(st);
    let next: Vec<Value> = if in_chapters
        && let Some(b) = current
        && let Some(chs) = st.chapters_cache.get(&b.id)
    {
        let link = book_link(b);
        let art = book_art(st, b);
        chs.iter()
            .filter(|c| c.start > st.pos + 2.0)
            .map(|c| chapter_to_track(b, c, &link, &art))
            .collect()
    } else {
        visible_book_indices(&st.books, st.current_book_id.as_deref(), active)
            .into_iter()
            .map(|i| {
                let b = &st.books[i];
                let pct = book_progress_label(st, b);
                let art = book_art(st, b);
                book_to_track(b, None, b.duration, &book_link(b), pct.as_deref(), &art)
            })
            .collect()
    };
    let cover = if active {
        current.map(|b| book_art(st, b)).unwrap_or_default()
    } else {
        String::new()
    };
    let link = if active {
        current.map(book_link).unwrap_or_default()
    } else {
        String::new()
    };
    json!({
        "source": "audiobookshelf",
        "source_name": "Audiobookshelf",
        "playing": st.phase == Phase::Playing,
        "paused": st.phase == Phase::Paused,
        "loading": false,
        "track": track,
        "album": if active {
            current.map_or("", |b| b.title.as_str())
        } else {
            ""
        },
        "cover": cover,
        "link": link,
        "pos": if active { st.pos } else { 0.0 },
        "dur": if active { st.dur.max(0.0).round() as i64 } else { 0 },
        "next": next,
        "queue": next.len(),
        "wave": false,
        "can_reorder": !in_chapters && next.len() > 1,
        "repeat_mode": "off",
        "radio": false,
        "repeat": false,
        "liked": false,
        "can_like": false,
        "liked_ids": [],
        "history": [],
        "error": st.error
    })
}

fn filter_books<'a>(books: &'a [AbsBook], query: &str) -> Vec<&'a AbsBook> {
    let q = norm(query);
    if q.is_empty() {
        return books.iter().collect();
    }
    let tokens: Vec<&str> = q.split_whitespace().collect();
    books
        .iter()
        .filter(|b| {
            let hay = format!("{} {} {}", norm(&b.title), norm(&b.author), norm(&b.narrator));
            tokens.iter().all(|t| hay.contains(t))
        })
        .collect()
}

struct AbsPlugin {
    host: HostLink,
    state: Arc<Mutex<State>>,
    core_gain: Arc<AtomicU32>,
    book_volume: Arc<AtomicU32>,
    gain: Arc<AtomicU32>,
    pause_rewind_sec: Arc<AtomicU32>,
    data_dir: PathBuf,
    generation_seq: Arc<AtomicU64>,
    library_gen_seq: Arc<AtomicU64>,
}

impl AbsPlugin {
    fn new(settings: &Map<String, Value>, host: HostLink) -> Self {
        let data_dir = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        let config = config_from_settings(settings);
        let progress = ProgressStore::load(&data_dir);
        let last_id = progress.last_book_id.clone();
        let vol = (parse_num(settings, "volume", 0.0, 100.0, 100.0) / 100.0) as f32;
        let rewind = parse_num(settings, "pause_rewind_sec", 0.0, 60.0, 5.0) as f32;

        let plugin = Self {
            host,
            state: Arc::new(Mutex::new(State {
                config: config.clone(),
                progress,
                current_book_id: last_id,
                ..State::default()
            })),
            core_gain: Arc::new(AtomicU32::new(1.0f32.to_bits())),
            book_volume: Arc::new(AtomicU32::new(vol.to_bits())),
            gain: Arc::new(AtomicU32::new(vol.to_bits())),
            pause_rewind_sec: Arc::new(AtomicU32::new(rewind.to_bits())),
            data_dir,
            generation_seq: Arc::new(AtomicU64::new(1)),
            library_gen_seq: Arc::new(AtomicU64::new(1)),
        };

        if let Some(cfg) = config {
            plugin.spawn_library_load(cfg, false);
        }
        plugin
    }

    fn spawn_library_load(&self, cfg: AbsConfig, clear_chapters: bool) {
        let my_gen = self.library_gen_seq.fetch_add(1, Ordering::Relaxed);
        self.state.lock().unwrap().library_gen = my_gen;
        let state_arc = self.state.clone();
        let host = self.host.clone();
        let data_dir = self.data_dir.clone();
        tokio::spawn(async move {
            let mut attempt = 0usize;
            loop {
                attempt += 1;
                match abs::fetch_library(&cfg).await {
                    Ok((lib_name, books)) => {
                        let srv_prog = abs::fetch_all_progress(&cfg).await;
                        let saved_order = load_book_order(&data_dir);
                        let ordered_books = apply_saved_book_order(books, &saved_order);
                        let count = ordered_books.len();
                        let remote = {
                            let mut st = state_arc.lock().unwrap();
                            if st.library_gen != my_gen {
                                return;
                            }
                            st.library_name = lib_name.clone();
                            st.books = ordered_books.clone();
                            st.server_progress = srv_prog;
                            if clear_chapters {
                                st.chapters_cache.clear();
                            }
                            if st.phase == Phase::Idle {
                                st.error.clear();
                            }
                            build_remote_state(&st)
                        };
                        eprintln!(
                            "audiobookshelf: loaded {count} books from '{lib_name}' (attempt {attempt})"
                        );
                        let _ = host.call("music.state", remote, Duration::from_secs(2)).await;

                        let covers = load_cover_map(&cfg, &ordered_books).await;
                        let cover_count = covers.len();
                        let mut st = state_arc.lock().unwrap();
                        if st.library_gen == my_gen {
                            st.cover_cache = covers;
                            eprintln!("audiobookshelf: cached {cover_count} covers");
                        }
                        return;
                    }
                    Err(err) => {
                        let delay = library_retry_delay(attempt);
                        eprintln!(
                            "audiobookshelf: library load failed (attempt {attempt}): {err}; retrying in {}s",
                            delay.as_secs()
                        );
                        let remote = {
                            let mut st = state_arc.lock().unwrap();
                            if st.library_gen != my_gen {
                                return;
                            }
                            if st.books.is_empty() && st.phase == Phase::Idle {
                                st.error = err;
                                Some(build_remote_state(&st))
                            } else {
                                None
                            }
                        };
                        if let Some(remote) = remote {
                            let _ = host.call("music.state", remote, Duration::from_secs(2)).await;
                        }
                        tokio::time::sleep(delay).await;
                        if state_arc.lock().unwrap().library_gen != my_gen {
                            return;
                        }
                    }
                }
            }
        });
    }

    async fn ensure_library_loaded(&self) {
        let should_fetch = {
            let st = self.state.lock().unwrap();
            st.books.is_empty() && st.config.is_some()
        };
        if should_fetch
            && let Err(e) = self.refresh_now().await
        {
            eprintln!("audiobookshelf: on-demand library load failed: {e}");
        }
    }

    fn update_effective_gain(&self) {
        let core = f32::from_bits(self.core_gain.load(Ordering::Relaxed)).clamp(0.0, 1.0);
        let book = f32::from_bits(self.book_volume.load(Ordering::Relaxed)).clamp(0.0, 1.0);
        self.gain.store((core * book).clamp(0.0, 1.0).to_bits(), Ordering::Relaxed);
    }

    fn rewind_sec(&self) -> f64 {
        f64::from(f32::from_bits(self.pause_rewind_sec.load(Ordering::Relaxed)).clamp(0.0, 60.0))
    }

    fn emit_state(&self) {
        let host = self.host.clone();
        let remote = {
            let st = self.state.lock().unwrap();
            build_remote_state(&st)
        };
        tokio::spawn(async move {
            let _ = host.call("music.state", remote, Duration::from_secs(2)).await;
        });
    }

    fn halt(&self, paused: bool) {
        let (cancel, task, sync_job, close_job) = {
            let mut st = self.state.lock().unwrap();
            st.generation = st.generation.wrapping_add(1);
            let cancel = st.cancel.take();
            st.seek_req = None;
            let task = st.task.take();
            let rewound = apply_pause_rewind(st.pos, self.rewind_sec());
            if let Some(bid) = st.current_book_id.clone()
                && st.phase != Phase::Idle
            {
                let tr_idx = st.current_track_idx;
                st.progress.set(&bid, tr_idx, rewound);
                st.progress.save(&self.data_dir);
            }
            let sync_job = match (&st.config, &st.current_book_id) {
                (Some(cfg), Some(bid)) if st.phase != Phase::Idle => {
                    Some((cfg.clone(), bid.clone(), st.session_id.clone(), rewound, st.dur))
                }
                _ => None,
            };
            let close_job = if !paused {
                let sid = st.session_id.take();
                st.config
                    .clone()
                    .zip(sid)
                    .map(|(c, s)| (c, s, rewound, st.dur))
            } else {
                None
            };
            if paused && st.phase != Phase::Idle {
                st.phase = Phase::Paused;
                st.pos = rewound;
            } else {
                st.phase = Phase::Idle;
                st.error.clear();
            }
            (cancel, task, sync_job, close_job)
        };
        if let Some(c) = cancel {
            c.store(true, Ordering::Relaxed);
        }
        if let Some(t) = task {
            t.abort();
        }
        if let Some((cfg, bid, sid, pos, dur)) = sync_job {
            tokio::spawn(async move {
                abs::sync_progress(&cfg, &bid, sid.as_deref(), pos, dur, false).await;
            });
        }
        if let Some((cfg, sid, pos, dur)) = close_job {
            tokio::spawn(async move {
                abs::close_session(&cfg, &sid, pos, dur).await;
            });
        }
        self.emit_state();
    }

    fn launch_book(
        &self,
        book: AbsBook,
        restart: bool,
        track_override: Option<usize>,
        start_override_sec: Option<f64>,
    ) {
        let cfg = {
            let mut st = self.state.lock().unwrap();
            if let Some(c) = st.cancel.take() {
                c.store(true, Ordering::Relaxed);
            }
            if let Some(t) = st.task.take() {
                t.abort();
            }
            st.seek_req = None;
            st.current_book_id = Some(book.id.clone());
            st.phase = Phase::Playing;
            st.error.clear();
            st.dur = book.duration;
            st.config.clone()
        };
        let Some(cfg) = cfg else {
            let mut st = self.state.lock().unwrap();
            st.phase = Phase::Idle;
            st.error = "не заданы адрес сервера и API-ключ Audiobookshelf".into();
            drop(st);
            self.emit_state();
            return;
        };

        let generation = self.generation_seq.fetch_add(1, Ordering::Relaxed);
        let cancel = Arc::new(AtomicBool::new(false));
        let seek_req = Arc::new(Mutex::new(None));
        {
            let mut st = self.state.lock().unwrap();
            st.generation = generation;
            st.cancel = Some(cancel.clone());
            st.seek_req = Some(seek_req.clone());
        }
        self.emit_state();

        let host = self.host.clone();
        let state_arc = self.state.clone();
        let gain_arc = self.gain.clone();
        let rewind_arc = self.pause_rewind_sec.clone();
        let data_dir = self.data_dir.clone();
        let helper = player::mini1_helper(&self.data_dir);
        let gen_seq = self.generation_seq.clone();

        let task = tokio::spawn(async move {
            let plan = match abs::open_playback(&cfg, &book.id).await {
                Ok(p) => p,
                Err(err) => {
                    eprintln!("audiobookshelf: open_playback failed ({}): {err}", book.title);
                    let mut st = state_arc.lock().unwrap();
                    if st.generation == generation {
                        st.phase = Phase::Idle;
                        st.error = err;
                        let remote = build_remote_state(&st);
                        let h = host.clone();
                        tokio::spawn(async move {
                            let _ = h.call("music.state", remote, Duration::from_secs(2)).await;
                        });
                    }
                    return;
                }
            };
            if cancel.load(Ordering::Relaxed) {
                return;
            }
            let local_saved = state_arc
                .lock()
                .unwrap()
                .progress
                .get(&book.id)
                .map(|p| p.pos_sec)
                .unwrap_or(0.0);
            let rewind = f64::from(f32::from_bits(rewind_arc.load(Ordering::Relaxed)).clamp(0.0, 60.0));
            let base_pos = if plan.current_time > 0.0 {
                plan.current_time
            } else {
                local_saved
            };
            let (mut track_idx, mut local_start) = match (start_override_sec, track_override) {
                (Some(sec), _) => abs::track_index_for_time(&plan.tracks, sec),
                (None, Some(idx)) if idx < plan.tracks.len() => (idx, 0.0),
                _ if restart => (0, 0.0),
                _ => abs::track_index_for_time(&plan.tracks, apply_pause_rewind(base_pos, rewind)),
            };
            let total_dur = plan.total_duration.max(book.duration);
            let session_id = plan.session_id.clone();
            {
                let mut st = state_arc.lock().unwrap();
                if st.generation != generation {
                    return;
                }
                st.session_id = session_id.clone();
                st.tracks = plan.tracks.clone();
                st.dur = total_dur;
                st.current_track_idx = track_idx;
                let global_start = plan.tracks[track_idx].start_offset + local_start;
                st.pos = global_start;
                let remote = build_remote_state(&st);
                let h = host.clone();
                tokio::spawn(async move {
                    let _ = h.call("music.state", remote, Duration::from_secs(2)).await;
                });
            }

            // Stream tracks sequentially, advancing automatically at EOF.
            while track_idx < plan.tracks.len() && !cancel.load(Ordering::Relaxed) {
                let tr = &plan.tracks[track_idx];
                let start_offset = tr.start_offset;
                let last_save = Mutex::new(Instant::now());
                let last_sync = Mutex::new(Instant::now());
                let last_emit = Mutex::new(Instant::now());

                {
                    let mut st = state_arc.lock().unwrap();
                    if st.generation != generation {
                        return;
                    }
                    st.current_track_idx = track_idx;
                    st.pos = start_offset + local_start;
                }

                let state_dur = state_arc.clone();
                let on_duration: Arc<dyn Fn(f64) + Send + Sync> = Arc::new(move |d| {
                    let mut st = state_dur.lock().unwrap();
                    if st.generation == generation && st.dur <= 0.0 && d > 0.0 {
                        st.dur = d;
                    }
                });

                let state_prog = state_arc.clone();
                let host_prog = host.clone();
                let dir_prog = data_dir.clone();
                let cfg_prog = cfg.clone();
                let bid_prog = book.id.clone();
                let sid_prog = session_id.clone();
                let host_ready = host.clone();
                let state_ready = state_arc.clone();
                let g_arc = gain_arc.clone();
                let track_idx_cur = track_idx;

                let outcome = player::play_url(
                    tr.url.clone(),
                    Some(cfg.bearer()),
                    local_start,
                    host.clone(),
                    helper.clone(),
                    cancel.clone(),
                    seek_req.clone(),
                    move || f32::from_bits(g_arc.load(Ordering::Relaxed)).clamp(0.0, 1.0),
                    on_duration,
                    move |local_pos| {
                        let global_pos = start_offset + local_pos;
                        let mut st = state_prog.lock().unwrap();
                        if st.generation != generation {
                            return;
                        }
                        st.pos = global_pos;
                        let dur_now = st.dur;
                        if last_save.lock().unwrap().elapsed() >= LOCAL_SAVE_EVERY {
                            *last_save.lock().unwrap() = Instant::now();
                            st.progress.set(&bid_prog, track_idx_cur, global_pos);
                            st.progress.save(&dir_prog);
                        }
                        if last_sync.lock().unwrap().elapsed() >= SERVER_SYNC_EVERY {
                            *last_sync.lock().unwrap() = Instant::now();
                            let c = cfg_prog.clone();
                            let b = bid_prog.clone();
                            let s = sid_prog.clone();
                            tokio::spawn(async move {
                                abs::sync_progress(&c, &b, s.as_deref(), global_pos, dur_now, false).await;
                            });
                        }
                        if last_emit.lock().unwrap().elapsed() >= Duration::from_secs(2) {
                            *last_emit.lock().unwrap() = Instant::now();
                            let remote = build_remote_state(&st);
                            let h = host_prog.clone();
                            tokio::spawn(async move {
                                let _ = h.call("music.state", remote, Duration::from_secs(2)).await;
                            });
                        }
                    },
                    move || {
                        let st = state_ready.lock().unwrap();
                        if st.generation == generation {
                            let remote = build_remote_state(&st);
                            let h = host_ready.clone();
                            tokio::spawn(async move {
                                let _ = h.call("music.state", remote, Duration::from_secs(2)).await;
                            });
                        }
                    },
                )
                .await;

                match outcome {
                    PlayOutcome::Finished => {
                        track_idx += 1;
                        local_start = 0.0;
                    }
                    PlayOutcome::Cancelled => return,
                    PlayOutcome::Error(err) => {
                        eprintln!("audiobookshelf: playback error ({}): {err}", book.title);
                        let mut st = state_arc.lock().unwrap();
                        if st.generation == generation {
                            st.phase = Phase::Idle;
                            st.error = err;
                            let remote = build_remote_state(&st);
                            let h = host.clone();
                            tokio::spawn(async move {
                                let _ = h.call("music.state", remote, Duration::from_secs(2)).await;
                            });
                        }
                        return;
                    }
                }
            }

            // Reached end of book cleanly!
            let _ = gen_seq;
            {
                let mut st = state_arc.lock().unwrap();
                if st.generation == generation {
                    st.phase = Phase::Idle;
                    st.pos = total_dur;
                    st.progress.set(&book.id, 0, 0.0);
                    st.server_progress.insert(book.id.clone(), (total_dur, true));
                    st.progress.save(&data_dir);
                    let remote = build_remote_state(&st);
                    let h = host.clone();
                    tokio::spawn(async move {
                        let _ = h.call("music.state", remote, Duration::from_secs(2)).await;
                    });
                }
            }
            abs::sync_progress(&cfg, &book.id, session_id.as_deref(), total_dur, total_dur, true).await;
            if let Some(sid) = session_id {
                abs::close_session(&cfg, &sid, total_dur, total_dur).await;
            }
        });

        self.state.lock().unwrap().task = Some(task);
    }

    fn pick_resume_book(&self) -> Option<AbsBook> {
        let st = self.state.lock().unwrap();
        if st.books.is_empty() {
            return None;
        }
        if let Some(id) = st.current_book_id.as_deref()
            && let Some(b) = st.books.iter().find(|b| b.id == id)
        {
            return Some(b.clone());
        }
        if let Some(id) = st.progress.last_book_id.as_deref()
            && let Some(b) = st.books.iter().find(|b| b.id == id)
        {
            return Some(b.clone());
        }
        st.books.first().cloned()
    }

    fn seek_global(&self, target_global: f64) -> Result<(), String> {
        let (req_opt, need_switch_track) = {
            let mut st = self.state.lock().unwrap();
            if st.phase == Phase::Idle {
                return Err("сейчас книга не воспроизводится".into());
            }
            let clamped = if st.dur > 0.0 {
                target_global.clamp(0.0, (st.dur - 0.5).max(0.0))
            } else {
                target_global.max(0.0)
            };
            let (target_idx, local_pos) = abs::track_index_for_time(&st.tracks, clamped);
            if target_idx == st.current_track_idx {
                st.pos = clamped;
                (st.seek_req.clone(), Some((None, local_pos)))
            } else {
                let book = st
                    .current_book_id
                    .as_deref()
                    .and_then(|id| st.books.iter().find(|b| b.id == id))
                    .cloned();
                (None, Some((book.map(|b| (b, target_idx)), local_pos)))
            }
        };
        if let Some((Some((book, idx)), _)) = need_switch_track {
            self.launch_book(book, false, Some(idx), None);
            return Ok(());
        }
        if let (Some(req), Some((_, local_pos))) = (req_opt, need_switch_track) {
            *req.lock().unwrap() = Some(local_pos);
        }
        self.emit_state();
        Ok(())
    }

    fn step_track(&self, delta: isize) -> Result<AbsBook, String> {
        let (book, track_override) = {
            let st = self.state.lock().unwrap();
            if st.books.is_empty() {
                return Err("библиотека книг пуста".into());
            }
            let cur_b_idx = st
                .current_book_id
                .as_deref()
                .and_then(|id| st.books.iter().position(|b| b.id == id))
                .unwrap_or(0);
            let cur_book = &st.books[cur_b_idx];
            if delta < 0 && st.pos > 5.0 && st.current_track_idx == 0 {
                (cur_book.clone(), Some(0))
            } else if delta > 0 && st.current_track_idx + 1 < st.tracks.len() {
                (cur_book.clone(), Some(st.current_track_idx + 1))
            } else if delta < 0 && st.current_track_idx > 0 {
                (cur_book.clone(), Some(st.current_track_idx - 1))
            } else {
                let len = st.books.len() as isize;
                let next_idx = (cur_b_idx as isize + delta).rem_euclid(len) as usize;
                (st.books[next_idx].clone(), None)
            }
        };
        self.launch_book(book.clone(), false, track_override, None);
        Ok(book)
    }

    async fn load_chapters(&self, book_id: &str, refresh: bool) -> Result<Vec<AbsChapter>, String> {
        if !refresh
            && let Some(cached) = self.state.lock().unwrap().chapters_cache.get(book_id).cloned()
        {
            return Ok(cached);
        }
        let cfg = self
            .state
            .lock()
            .unwrap()
            .config
            .clone()
            .ok_or("не заданы адрес сервера и API-ключ Audiobookshelf")?;
        let chapters = abs::fetch_book_chapters(&cfg, book_id).await?;
        self.state
            .lock()
            .unwrap()
            .chapters_cache
            .insert(book_id.to_string(), chapters.clone());
        Ok(chapters)
    }

    async fn refresh_now(&self) -> Result<(String, usize), String> {
        let cfg = self
            .state
            .lock()
            .unwrap()
            .config
            .clone()
            .ok_or("укажите адрес сервера и API-ключ Audiobookshelf в настройках плагина")?;
        let start_gen = self.library_gen_seq.load(Ordering::Relaxed);
        let (lib_name, books) = abs::fetch_library(&cfg).await?;
        let srv_prog = abs::fetch_all_progress(&cfg).await;
        let saved_order = load_book_order(&self.data_dir);
        let ordered_books = apply_saved_book_order(books, &saved_order);
        let count = ordered_books.len();
        let covers_books = ordered_books.clone();
        let my_gen = {
            let mut st = self.state.lock().unwrap();
            // Do not overwrite if configure() changed settings while this request was in flight.
            if self.library_gen_seq.load(Ordering::Relaxed) != start_gen {
                return Ok((lib_name, count));
            }
            let new_gen = self.library_gen_seq.fetch_add(1, Ordering::Relaxed);
            st.library_gen = new_gen;
            st.library_name = lib_name.clone();
            st.books = ordered_books;
            st.server_progress = srv_prog;
            st.chapters_cache.clear();
            if st.phase == Phase::Idle {
                st.error.clear();
            }
            new_gen
        };
        let state_arc = self.state.clone();
        tokio::spawn(async move {
            let covers = load_cover_map(&cfg, &covers_books).await;
            let mut st = state_arc.lock().unwrap();
            if st.library_gen == my_gen {
                st.cover_cache = covers;
            }
        });
        Ok((lib_name, count))
    }

    fn queue_state(&self) -> Value {
        let st = self.state.lock().unwrap();
        let current = st
            .current_book_id
            .as_deref()
            .and_then(|id| st.books.iter().find(|b| b.id == id));
        let track = if st.phase != Phase::Idle {
            current
                .map(|b| {
                    let pct = book_progress_label(&st, b);
                    let art = book_art(&st, b);
                    book_to_track(b, None, st.dur.max(b.duration), "", pct.as_deref(), &art)
                })
                .unwrap_or_else(empty_track)
        } else {
            empty_track()
        };
        let next: Vec<Value> = st
            .books
            .iter()
            .filter(|b| Some(b.id.as_str()) != st.current_book_id.as_deref())
            .map(|b| {
                let pct = book_progress_label(&st, b);
                let art = book_art(&st, b);
                book_to_track(b, None, b.duration, "", pct.as_deref(), &art)
            })
            .collect();
        json!({
            "track": track,
            "next": next,
            "history": [],
            "liked": [],
            "index": 0,
            "playing": st.phase == Phase::Playing,
            "paused": st.phase == Phase::Paused,
        })
    }

    fn remote_state(&self) -> Value {
        build_remote_state(&self.state.lock().unwrap())
    }

    fn render_widget(&self) -> Value {
        let st = self.state.lock().unwrap();
        let (badge, accent) = match st.phase {
            Phase::Playing => ("Играет", "ok"),
            Phase::Paused => ("Пауза", "warn"),
            Phase::Idle if !st.error.is_empty() => ("Ошибка", "bad"),
            Phase::Idle => ("Готов", ""),
        };
        if st.books.is_empty() {
            return json!({
                "title": "Аудиокниги",
                "badge": badge,
                "accent": accent,
                "blocks": [{
                    "type": "text",
                    "text": if !st.error.is_empty() { st.error.as_str() } else { "Библиотека пуста или сервер не настроен." },
                    "muted": st.error.is_empty()
                }]
            });
        }
        let target = st
            .current_book_id
            .as_deref()
            .and_then(|id| st.books.iter().find(|b| b.id == id))
            .or_else(|| st.books.first());
        let Some(book) = target else {
            return json!({ "title": "Аудиокниги", "badge": badge, "accent": accent, "blocks": [] });
        };
        let is_cur = st.phase != Phase::Idle && st.current_book_id.as_deref() == Some(book.id.as_str());
        let (srv_pos, finished) = st.server_progress.get(&book.id).copied().unwrap_or((0.0, false));
        let local_pos = st.progress.get(&book.id).map_or(0.0, |p| p.pos_sec);
        let pos = if is_cur { st.pos.max(0.0) } else { srv_pos.max(local_pos) };
        let dur = if is_cur { st.dur.max(book.duration) } else { book.duration };
        let pct_label = abs::format_progress_pct(pos, dur, finished && !is_cur).unwrap_or_else(|| "0%".into());

        let mut blocks: Vec<Value> = vec![json!({
            "type": "stat",
            "value": book.title,
            "label": book.display_author(),
            "hint": if is_cur { "" } else { "последняя / первая в списке" },
            "tone": if st.phase == Phase::Playing { "ok" } else { "" }
        })];
        if dur > 1.0 {
            blocks.push(json!({
                "type": "progress",
                "label": "Прогресс",
                "value": pos.min(dur).round() as i64,
                "max": dur.round() as i64,
                "hint": pct_label
            }));
        }
        let mut actions: Vec<Value> = Vec::new();
        if st.phase == Phase::Playing {
            actions.push(json!({ "label": "-30 с", "action": "rewind" }));
            actions.push(json!({ "label": "Пауза", "action": "pause", "primary": true }));
            actions.push(json!({ "label": "+30 с", "action": "forward" }));
            actions.push(json!({ "label": "Стоп", "action": "stop", "danger": true }));
        } else {
            actions.push(json!({ "label": "Продолжить", "action": "play", "primary": true }));
        }
        blocks.push(json!({ "type": "actions", "items": actions }));
        json!({
            "title": "Аудиокниги",
            "subtitle": format!("Книг: {}", st.books.len()),
            "badge": badge,
            "accent": accent,
            "blocks": blocks
        })
    }

    async fn handle_music(&self, params: &Value) -> Value {
        let op = params["op"].as_str().unwrap_or("");
        let args = &params["args"];
        let ok = |val: Value| json!({ "value": val, "state": self.remote_state() });
        let err = |msg: String| json!({ "error": msg, "state": self.remote_state() });

        match op {
            "state" | "status" => ok(self.remote_state()),
            "snapshot" => {
                let snap = build_snapshot(&self.state.lock().unwrap());
                ok(snap)
            }
            "queue" => ok(self.queue_state()),
            "library" => {
                if args["refresh"] == true {
                    if let Err(e) = self.refresh_now().await {
                        eprintln!("audiobookshelf: library refresh failed: {e}");
                    }
                } else {
                    self.ensure_library_loaded().await;
                }
                let playlists: Vec<Value> = {
                    let st = self.state.lock().unwrap();
                    st.books
                        .iter()
                        .map(|b| {
                            let count = st
                                .chapters_cache
                                .get(&b.id)
                                .map_or(b.num_chapters, Vec::len);
                            let pct = book_progress_label(&st, b);
                            let url = st
                                .config
                                .as_ref()
                                .map(|c| format!("{}/item/{}", c.base_url, b.id))
                                .unwrap_or_default();
                            json!({
                                "ID": b.id,
                                "Title": b.title,
                                "Author": author_with_progress(b, pct.as_deref()),
                                "RawAuthor": if b.author.is_empty() { "—" } else { b.author.as_str() },
                                "Narrator": if b.narrator.is_empty() { "—" } else { b.narrator.as_str() },
                                "Progress": pct.as_deref().unwrap_or("0%"),
                                "Count": count,
                                "Art": book_art(&st, b),
                                "Url": url,
                                "Generated": false
                            })
                        })
                        .collect()
                };
                ok(json!({
                    "liked": false,
                    "liked_count": 0,
                    "sections": [],
                    "settings_preview": true,
                    "preview_title": "Книги на сервере",
                    "preview_columns": [
                        { "key": "Title", "label": "Название" },
                        { "key": "RawAuthor", "label": "Автор" },
                        { "key": "Narrator", "label": "Чтец" },
                        { "key": "Progress", "label": "Прогресс" }
                    ],
                    "playlists": playlists,
                    "albums": [],
                    "artists": []
                }))
            }
            "playlist_items" => {
                self.ensure_library_loaded().await;
                let pl_id = args["id"].as_str().unwrap_or("").trim();
                let refresh = args["refresh"] == true;
                let (book, link) = {
                    let st = self.state.lock().unwrap();
                    let found = st
                        .books
                        .iter()
                        .find(|b| b.id == pl_id)
                        .cloned()
                        .or_else(|| {
                            if pl_id == "books" {
                                st.books.first().cloned()
                            } else {
                                None
                            }
                        });
                    let link = match (&st.config, &found) {
                        (Some(c), Some(b)) => format!("{}/item/{}", c.base_url, b.id),
                        _ => String::new(),
                    };
                    (found, link)
                };
                let Some(book) = book else {
                    return err("Книга не найдена в библиотеке Audiobookshelf.".into());
                };
                let chapters = match self.load_chapters(&book.id, refresh).await {
                    Ok(chs) => chs,
                    Err(e) => {
                        eprintln!("audiobookshelf: chapters fetch failed ({}): {e}", book.title);
                        Vec::new()
                    }
                };
                let art = {
                    let st = self.state.lock().unwrap();
                    book_art(&st, &book)
                };
                let items: Vec<Value> = if chapters.is_empty() {
                    let pct = book_progress_label(&self.state.lock().unwrap(), &book);
                    vec![book_to_track(&book, None, book.duration, &link, pct.as_deref(), &art)]
                } else {
                    chapters
                        .iter()
                        .map(|ch| chapter_to_track(&book, ch, &link, &art))
                        .collect()
                };
                ok(json!({ "title": book.title, "items": items, "tracks": items }))
            }
            "play_playlist" => {
                self.ensure_library_loaded().await;
                let pl_id = args["id"].as_str().unwrap_or("").trim();
                let idx_opt = args["index"].as_u64().map(|n| n as usize);
                let book = {
                    let st = self.state.lock().unwrap();
                    if !pl_id.is_empty() && pl_id != "books" {
                        st.books.iter().find(|b| b.id == pl_id).cloned()
                    } else if let Some(idx) = idx_opt {
                        st.books.get(idx).or_else(|| st.books.first()).cloned()
                    } else {
                        st.books.first().cloned()
                    }
                };
                let Some(book) = book else {
                    return err("Библиотека Audiobookshelf пуста.".into());
                };
                let start_sec = match idx_opt {
                    Some(idx) if !pl_id.is_empty() && pl_id != "books" => self
                        .load_chapters(&book.id, false)
                        .await
                        .ok()
                        .and_then(|chs| chs.get(idx).map(|c| c.start)),
                    _ => None,
                };
                self.launch_book(book.clone(), false, None, start_sec);
                ok(book_to_track(&book, None, book.duration, "", None, ""))
            }
            "search" => {
                self.ensure_library_loaded().await;
                let q = args["query"].as_str().unwrap_or("").trim();
                let items: Vec<Value> = {
                    let st = self.state.lock().unwrap();
                    filter_books(&st.books, q)
                        .into_iter()
                        .map(|b| {
                            let link = st
                                .config
                                .as_ref()
                                .map(|c| format!("{}/item/{}", c.base_url, b.id))
                                .unwrap_or_default();
                            let pct = book_progress_label(&st, b);
                            let art = book_art(&st, b);
                            book_to_track(b, None, b.duration, &link, pct.as_deref(), &art)
                        })
                        .collect()
                };
                ok(json!(items))
            }
            "play" => {
                self.ensure_library_loaded().await;
                let query = args["query"].as_str().unwrap_or("").trim();
                let book = if is_generic_book_query(query) {
                    self.pick_resume_book()
                } else {
                    let books = self.state.lock().unwrap().books.clone();
                    find_book(&books, query)
                };
                let Some(book) = book else {
                    return err(format!("книга «{query}» не найдена в Audiobookshelf"));
                };
                self.launch_book(book.clone(), false, None, None);
                ok(book_to_track(&book, None, book.duration, "", None, ""))
            }
            "play_id" => {
                self.ensure_library_loaded().await;
                let raw_id = args["id"].as_str().unwrap_or("").trim();
                let (book_id, start_sec) = parse_book_target(raw_id);
                let found = self
                    .state
                    .lock()
                    .unwrap()
                    .books
                    .iter()
                    .find(|b| b.id == book_id)
                    .cloned();
                let Some(book) = found else {
                    return err("книга не найдена".into());
                };
                let ch_title = if let Some(sec) = start_sec {
                    self.state
                        .lock()
                        .unwrap()
                        .chapters_cache
                        .get(&book.id)
                        .and_then(|chs| chs.iter().find(|c| (c.start - sec).abs() < 1.5))
                        .map(|c| c.title.clone())
                } else {
                    None
                };
                self.launch_book(book.clone(), false, None, start_sec);
                ok(book_to_track(&book, ch_title.as_deref(), book.duration, "", None, ""))
            }
            "pause" => {
                self.halt(true);
                ok(self.remote_state())
            }
            "resume" => {
                self.ensure_library_loaded().await;
                let Some(book) = self.pick_resume_book() else {
                    return err("библиотека Audiobookshelf пуста".into());
                };
                self.launch_book(book.clone(), false, None, None);
                ok(book_to_track(&book, None, book.duration, "", None, ""))
            }
            "stop" => {
                self.halt(false);
                ok(self.remote_state())
            }
            "seek" => {
                let cur_pos = self.state.lock().unwrap().pos;
                let target = if let Some(p) = args["pos"].as_f64() {
                    p
                } else if args["abs"] == true {
                    args["delta"].as_f64().unwrap_or(cur_pos)
                } else if let Some(d) = args["delta"].as_f64() {
                    cur_pos + d
                } else {
                    cur_pos
                };
                match self.seek_global(target) {
                    Ok(()) => ok(self.remote_state()),
                    Err(e) => err(e),
                }
            }
            "next" => match self.step_track(1) {
                Ok(b) => ok(book_to_track(&b, None, b.duration, "", None, "")),
                Err(e) => err(e),
            },
            "prev" | "previous" => match self.step_track(-1) {
                Ok(b) => ok(book_to_track(&b, None, b.duration, "", None, "")),
                Err(e) => err(e),
            },
            "queue_move" => {
                let (Some(index), Some(to), Some(expected), Some(target)) = (
                    args["index"].as_u64(),
                    args["to"].as_u64(),
                    args["expected"].as_str(),
                    args["target"].as_str(),
                ) else {
                    return err("Укажите обе позиции и идентификаторы книг.".into());
                };
                let (snap, saved_ids) = {
                    let mut st = self.state.lock().unwrap();
                    if showing_chapters(&st) {
                        return err("Порядок глав книги изменить нельзя.".into());
                    }
                    let cur_id = st.current_book_id.clone();
                    let active = st.phase != Phase::Idle;
                    let changed = match reorder_visible_books(
                        &mut st.books,
                        cur_id.as_deref(),
                        active,
                        index as usize,
                        to as usize,
                        expected,
                        target,
                    ) {
                        Ok(c) => c,
                        Err(e) => return err(e),
                    };
                    let ids = changed.then(|| st.books.iter().map(|b| b.id.clone()).collect::<Vec<_>>());
                    (build_snapshot(&st), ids)
                };
                if let Some(ids) = saved_ids {
                    save_book_order(&self.data_dir, &ids);
                }
                ok(snap)
            }
            "queue_play" => {
                let Some(index) = args["index"].as_u64() else {
                    return err("Неверный номер в очереди.".into());
                };
                let expected = args["expected"].as_str();
                let resolved = {
                    let st = self.state.lock().unwrap();
                    resolve_queue_target(&st, index as usize, expected)
                };
                let (book, start_sec, ch_title) = match resolved {
                    Ok(v) => v,
                    Err(e) => return err(e),
                };
                self.launch_book(book.clone(), false, None, start_sec);
                ok(book_to_track(&book, ch_title.as_deref(), book.duration, "", None, ""))
            }
            "unqueue" | "queue_remove" => {
                err("Удалять и добавлять книги можно на сервере Audiobookshelf.".into())
            }
            _ => ok(self.remote_state()),
        }
    }
}

impl Plugin for AbsPlugin {
    fn tools(&self) -> Vec<Value> {
        vec![json!({
            "type": "function",
            "name": "audiobookshelf_list",
            "description": "Возвращает список книг из сервера Audiobookshelf (название, автор, чтец). Вызывай ТОЛЬКО если человек просит перечислить или выбрать книгу. Если человек просто сказал «включи книгу» / «продолжи книгу» — сразу вызывай play_music с source=\"audiobookshelf\" и query=\"аудиокнига\".",
            "parameters": { "type": "object", "properties": {} }
        })]
    }

    fn configure(&self, settings: Map<String, Value>) {
        let vol = (parse_num(&settings, "volume", 0.0, 100.0, 100.0) / 100.0) as f32;
        let rewind = parse_num(&settings, "pause_rewind_sec", 0.0, 60.0, 5.0) as f32;
        self.book_volume.store(vol.to_bits(), Ordering::Relaxed);
        self.pause_rewind_sec.store(rewind.to_bits(), Ordering::Relaxed);
        self.update_effective_gain();
        let next_cfg = config_from_settings(&settings);
        self.state.lock().unwrap().config = next_cfg.clone();

        if let Some(cfg) = next_cfg {
            self.spawn_library_load(cfg, true);
        } else {
            let next_gen = self.library_gen_seq.fetch_add(1, Ordering::Relaxed);
            let mut st = self.state.lock().unwrap();
            st.library_gen = next_gen;
            st.library_name.clear();
            st.books.clear();
            st.server_progress.clear();
            st.cover_cache.clear();
            st.chapters_cache.clear();
            st.error.clear();
        }
    }

    fn stop(&self) {
        self.halt(false);
    }

    fn request(&self, method: &str, params: Value) -> Response<'_> {
        let method = method.to_owned();
        Box::pin(async move {
            match method.as_str() {
                "volume" => {
                    if let Some(v) = params["v"].as_f64() {
                        self.core_gain
                            .store((v as f32).clamp(0.0, 1.0).to_bits(), Ordering::Relaxed);
                        self.update_effective_gain();
                    }
                    Ok(Value::Null)
                }
                "music" => Ok(self.handle_music(&params).await),
                "panel.widget.render" => {
                    self.ensure_library_loaded().await;
                    Ok(self.render_widget())
                }
                "panel.widget.action" => {
                    let action = params["action"].as_str().unwrap_or("");
                    let msg = match action {
                        "play" => {
                            self.ensure_library_loaded().await;
                            let Some(book) = self.pick_resume_book() else {
                                return Err("Библиотека Audiobookshelf пуста.".into());
                            };
                            self.launch_book(book.clone(), false, None, None);
                            format!("Продолжаю «{}»", book.title)
                        }
                        "pause" => {
                            self.halt(true);
                            self.emit_state();
                            "Пауза".into()
                        }
                        "stop" => {
                            self.halt(false);
                            self.emit_state();
                            "Остановлено".into()
                        }
                        "rewind" => {
                            let cur = self.state.lock().unwrap().pos;
                            self.seek_global((cur - 30.0).max(0.0))?;
                            "Назад 30 с".into()
                        }
                        "forward" => {
                            let cur = self.state.lock().unwrap().pos;
                            self.seek_global(cur + 30.0)?;
                            "Вперёд 30 с".into()
                        }
                        _ => return Err(format!("Неизвестное действие виджета: {action}")),
                    };
                    let mut out = self.render_widget();
                    if let Some(obj) = out.as_object_mut() {
                        obj.insert("message".into(), json!(msg));
                    }
                    Ok(out)
                }
                "panel.action" => {
                    let action = params["action"].as_str().unwrap_or("");
                    match action {
                        "check-connection" | "refresh" => match self.refresh_now().await {
                            Ok((lib_name, count)) => Ok(json!({
                                "message": format!("Подключено к библиотеке «{lib_name}». Загружено книг: {count}.")
                            })),
                            Err(e) => Ok(json!({ "message": format!("Ошибка: {e}") })),
                        },
                        _ => Ok(json!({ "message": "Неизвестное действие." })),
                    }
                }
                "command" => {
                    let q = norm(params.as_str().unwrap_or(""));
                    if q.is_empty() {
                        return Ok(Value::Null);
                    }
                    if matches!(q.as_str(), "выключи книгу" | "выключи аудиокнигу" | "выключи аудиокниги" | "останови книгу") {
                        let active = self.state.lock().unwrap().phase != Phase::Idle;
                        if active {
                            self.halt(false);
                            return Ok(json!({
                                "handled": true,
                                "answer": "Выключил аудиокнигу.",
                                "state": build_remote_state(&self.state.lock().unwrap())
                            }));
                        }
                        return Ok(Value::Null);
                    }
                    if matches!(q.as_str(), "продолжи книгу" | "включи аудиокнигу" | "включи аудиокниги" | "включи книгу") {
                        self.ensure_library_loaded().await;
                        let Some(book) = self.pick_resume_book() else {
                            return Ok(json!({ "handled": true, "answer": "Библиотека Audiobookshelf пуста." }));
                        };
                        self.launch_book(book.clone(), false, None, None);
                        return Ok(json!({
                            "handled": true,
                            "answer": format!("Продолжаю «{}».", book.title),
                            "state": build_remote_state(&self.state.lock().unwrap())
                        }));
                    }
                    if matches!(q.as_str(), "начни книгу сначала" | "книгу сначала") {
                        self.ensure_library_loaded().await;
                        let Some(book) = self.pick_resume_book() else {
                            return Ok(Value::Null);
                        };
                        self.launch_book(book.clone(), true, None, None);
                        return Ok(json!({
                            "handled": true,
                            "answer": format!("Включаю «{}» сначала.", book.title),
                            "state": build_remote_state(&self.state.lock().unwrap())
                        }));
                    }
                    if matches!(q.as_str(), "следующая глава" | "следующую главу") {
                        if self.state.lock().unwrap().phase == Phase::Idle {
                            return Ok(Value::Null);
                        }
                        return match self.step_track(1) {
                            Ok(b) => Ok(json!({
                                "handled": true,
                                "answer": format!("Переключил вперёд: «{}».", b.title),
                                "state": build_remote_state(&self.state.lock().unwrap())
                            })),
                            Err(e) => Ok(json!({ "handled": true, "answer": e })),
                        };
                    }
                    if matches!(q.as_str(), "предыдущая глава" | "предыдущую главу") {
                        if self.state.lock().unwrap().phase == Phase::Idle {
                            return Ok(Value::Null);
                        }
                        return match self.step_track(-1) {
                            Ok(b) => Ok(json!({
                                "handled": true,
                                "answer": format!("Переключил назад: «{}».", b.title),
                                "state": build_remote_state(&self.state.lock().unwrap())
                            })),
                            Err(e) => Ok(json!({ "handled": true, "answer": e })),
                        };
                    }
                    if let Some(delta) = parse_seek_delta(&q) {
                        let (active, cur_pos) = {
                            let st = self.state.lock().unwrap();
                            (st.phase != Phase::Idle, st.pos)
                        };
                        if !active {
                            return Ok(Value::Null);
                        }
                        return match self.seek_global(cur_pos + delta) {
                            Ok(()) => Ok(json!({
                                "handled": true,
                                "answer": if delta >= 0.0 { "Перемотал вперёд." } else { "Отмотал назад." },
                                "state": build_remote_state(&self.state.lock().unwrap())
                            })),
                            Err(e) => Ok(json!({ "handled": true, "answer": e })),
                        };
                    }
                    if matches!(q.as_str(), "что за книга" | "что читает" | "какая книга играет") {
                        let st = self.state.lock().unwrap();
                        if st.phase == Phase::Idle {
                            return Ok(Value::Null);
                        }
                        let answer = st
                            .current_book_id
                            .as_deref()
                            .and_then(|id| st.books.iter().find(|b| b.id == id))
                            .map(|b| format!("Сейчас играет «{}» ({}).", b.title, b.display_author()))
                            .unwrap_or_else(|| "Сейчас книга не играет.".into());
                        return Ok(json!({ "handled": true, "answer": answer }));
                    }
                    Ok(Value::Null)
                }
                "tool" => {
                    let name = params["name"].as_str().unwrap_or("");
                    if name != "audiobookshelf_list" {
                        return Ok(json!({ "error": "неизвестный инструмент" }));
                    }
                    self.ensure_library_loaded().await;
                    let st = self.state.lock().unwrap();
                    if st.books.is_empty() {
                        return Ok(json!({ "result": "Библиотека Audiobookshelf пуста или сервер не настроен." }));
                    }
                    let lines: Vec<String> = st
                        .books
                        .iter()
                        .map(|b| format!("- {} — {}", b.title, b.display_author()))
                        .collect();
                    Ok(json!({ "result": lines.join("\n") }))
                }
                _ => Ok(Value::Null),
            }
        })
    }
}

async fn load_cover_map(cfg: &AbsConfig, books: &[AbsBook]) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for b in books.iter().filter(|b| !b.cover_url.is_empty()).take(MAX_CACHED_COVERS) {
        if let Some(data_url) = abs::fetch_cover_data_url(cfg, &b.id).await {
            map.insert(b.id.clone(), data_url);
        }
    }
    map
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    serve_rpc(|init, host| Ok(Box::new(AbsPlugin::new(&init.settings, host)))).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_books_by_title_author_and_narrator() {
        let books = vec![
            AbsBook {
                id: "1".into(),
                title: "Дюна".into(),
                author: "Фрэнк Герберт".into(),
                narrator: "Иван Иванов".into(),
                duration: 3600.0,
                num_chapters: 3,
                cover_url: String::new(),
            },
            AbsBook {
                id: "2".into(),
                title: "Солярис".into(),
                author: "Станислав Лем".into(),
                narrator: String::new(),
                duration: 1800.0,
                num_chapters: 1,
                cover_url: String::new(),
            },
        ];
        assert_eq!(find_book(&books, "дюна").map(|b| b.id), Some("1".into()));
        assert_eq!(find_book(&books, "лем").map(|b| b.id), Some("2".into()));
        assert_eq!(find_book(&books, "иван иванов").map(|b| b.id), Some("1".into()));
    }

    #[test]
    fn parses_voice_seek_deltas() {
        assert_eq!(parse_seek_delta("перемотай на 10 минут"), Some(600.0));
        assert_eq!(parse_seek_delta("отмотай назад на 15 секунд"), Some(-15.0));
        assert_eq!(parse_seek_delta("перемотай назад"), Some(-30.0));
        assert_eq!(parse_seek_delta("включи книгу"), None);
    }

    #[test]
    fn parses_book_chapter_target_id() {
        assert_eq!(parse_book_target("abc-123"), ("abc-123", None));
        assert_eq!(parse_book_target("abc-123#t=10211"), ("abc-123", Some(10211.0)));
        assert_eq!(parse_book_target("abc-123#t=bad"), ("abc-123", None));
    }

    #[test]
    fn backs_off_library_retry_delay_and_caps() {
        assert_eq!(library_retry_delay(0), Duration::from_secs(2));
        assert_eq!(library_retry_delay(1), Duration::from_secs(2));
        assert_eq!(library_retry_delay(2), Duration::from_secs(5));
        assert_eq!(library_retry_delay(3), Duration::from_secs(10));
        assert_eq!(library_retry_delay(4), Duration::from_secs(20));
        assert_eq!(library_retry_delay(5), Duration::from_secs(30));
        assert_eq!(library_retry_delay(99), Duration::from_secs(30));
    }

    fn sample_books() -> Vec<AbsBook> {
        ["b1", "b2", "b3", "b4"]
            .into_iter()
            .map(|id| AbsBook {
                id: id.into(),
                title: format!("Book {id}"),
                author: "Author".into(),
                narrator: String::new(),
                duration: 600.0,
                num_chapters: 1,
                cover_url: String::new(),
            })
            .collect()
    }

    #[test]
    fn book_order_persists_appends_new_and_skips_active() {
        let ordered = apply_saved_book_order(
            sample_books(),
            &["b3".into(), "gone".into(), "b1".into()],
        );
        let ids: Vec<&str> = ordered.iter().map(|b| b.id.as_str()).collect();
        assert_eq!(ids, vec!["b3", "b1", "b2", "b4"]);

        let mut books = sample_books();
        // Active is b2 -> visible queue is [b1, b3, b4].
        assert!(reorder_visible_books(&mut books, Some("b2"), true, 2, 0, "b4", "b1").unwrap());
        let after: Vec<&str> = books.iter().map(|b| b.id.as_str()).collect();
        assert_eq!(after, vec!["b4", "b2", "b1", "b3"]);
        assert!(reorder_visible_books(&mut books, Some("b2"), true, 0, 1, "wrong", "b1").is_err());
    }

    #[test]
    fn snapshot_enables_reorder_for_books_and_disables_for_chapters() {
        let mut st = State {
            books: sample_books(),
            phase: Phase::Idle,
            ..State::default()
        };
        let idle_snap = build_snapshot(&st);
        assert_eq!(idle_snap["can_reorder"], true);
        assert_eq!(idle_snap["queue"], 4);

        st.phase = Phase::Playing;
        st.current_book_id = Some("b1".into());
        st.pos = 10.0;
        st.chapters_cache.insert(
            "b1".into(),
            vec![
                AbsChapter { title: "Ch 1".into(), start: 0.0, end: 100.0 },
                AbsChapter { title: "Ch 2".into(), start: 100.0, end: 200.0 },
                AbsChapter { title: "Ch 3".into(), start: 200.0, end: 300.0 },
            ],
        );
        let ch_snap = build_snapshot(&st);
        assert_eq!(ch_snap["can_reorder"], false);
        assert_eq!(ch_snap["queue"], 2);
        let (picked, start, title) = resolve_queue_target(&st, 1, Some("b1#t=200")).unwrap();
        assert_eq!(picked.id, "b1");
        assert_eq!(start, Some(200.0));
        assert_eq!(title.as_deref(), Some("Ch 3"));
    }

    #[test]
    fn remote_state_marks_mixed_true() {
        let st = State {
            books: sample_books(),
            current_book_id: Some("b1".into()),
            phase: Phase::Playing,
            ..State::default()
        };
        assert_eq!(build_remote_state(&st)["mixed"], true);
    }
}
