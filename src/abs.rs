//! Async REST client for Audiobookshelf (compatible with v2.x / v3.x).
use base64::Engine as _;
use reqwest::Client;
use serde_json::{Value, json};
use std::{collections::HashMap, time::Duration};

const MAX_COVER_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug)]
pub struct AbsConfig {
    pub base_url: String,
    pub token: String,
    pub library_filter: String,
}

impl AbsConfig {
    pub fn from_settings(base_url: &str, token: &str, library: &str) -> Option<Self> {
        let base_url = base_url.trim().trim_end_matches('/').to_string();
        let token = token.trim().to_string();
        if base_url.is_empty() || token.is_empty() {
            return None;
        }
        Some(Self {
            base_url,
            token,
            library_filter: library.trim().to_string(),
        })
    }

    pub fn bearer(&self) -> String {
        format!("Bearer {}", self.token)
    }

    pub fn cover_url(&self, item_id: &str) -> String {
        format!("{}/api/items/{item_id}/cover", self.base_url)
    }

    pub fn cover_thumb_url(&self, item_id: &str) -> String {
        format!("{}/api/items/{item_id}/cover?width=256", self.base_url)
    }

    pub fn absolute_url(&self, raw: &str) -> String {
        if raw.starts_with("http://") || raw.starts_with("https://") {
            raw.to_string()
        } else if raw.starts_with('/') {
            format!("{}{raw}", self.base_url)
        } else {
            format!("{}/{raw}", self.base_url)
        }
    }
}

#[derive(Clone, Debug)]
pub struct AbsBook {
    pub id: String,
    pub title: String,
    pub author: String,
    pub narrator: String,
    pub duration: f64,
    pub num_chapters: usize,
    pub cover_url: String,
}

#[derive(Clone, Debug)]
pub struct AbsChapter {
    pub title: String,
    pub start: f64,
    pub end: f64,
}

impl AbsChapter {
    pub fn duration(&self) -> f64 {
        (self.end - self.start).max(0.0)
    }
}

impl AbsBook {
    pub fn display_author(&self) -> String {
        match (self.author.is_empty(), self.narrator.is_empty()) {
            (false, false) => format!("{} · озв. {}", self.author, self.narrator),
            (false, true) => self.author.clone(),
            (true, false) => format!("озв. {}", self.narrator),
            (true, true) => "Аудиокнига".into(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct AbsTrack {
    pub title: String,
    pub url: String,
    pub start_offset: f64,
    pub duration: f64,
}

#[derive(Clone, Debug)]
pub struct AbsPlaybackPlan {
    pub session_id: Option<String>,
    pub tracks: Vec<AbsTrack>,
    pub total_duration: f64,
    pub current_time: f64,
}

fn http_client() -> Result<Client, String> {
    Client::builder()
        .connect_timeout(Duration::from_secs(8))
        .timeout(Duration::from_secs(20))
        .user_agent("YaJarvisAudiobookshelf/0.1")
        .build()
        .map_err(|e| format!("ошибка HTTP-клиента: {e}"))
}

pub fn pick_library_id(libraries: &[Value], filter: &str) -> Option<(String, String)> {
    let want = filter.trim().to_lowercase();
    if !want.is_empty() {
        for lib in libraries {
            let id = lib["id"].as_str().unwrap_or("");
            let name = lib["name"].as_str().unwrap_or("");
            if !id.is_empty() && (id.to_lowercase() == want || name.to_lowercase() == want) {
                return Some((id.to_string(), name.to_string()));
            }
        }
    }
    for lib in libraries {
        if lib["mediaType"].as_str() == Some("book")
            && let Some(id) = lib["id"].as_str()
        {
            let name = lib["name"].as_str().unwrap_or("Книги");
            return Some((id.to_string(), name.to_string()));
        }
    }
    libraries.first().and_then(|lib| {
        let id = lib["id"].as_str()?;
        let name = lib["name"].as_str().unwrap_or("Библиотека");
        Some((id.to_string(), name.to_string()))
    })
}

pub fn parse_library_items(cfg: &AbsConfig, body: &Value) -> Vec<AbsBook> {
    let Some(items) = body["results"].as_array() else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let Some(id) = item["id"].as_str().filter(|s| !s.is_empty()) else {
            continue;
        };
        let meta = &item["media"]["metadata"];
        let title = meta["title"].as_str().unwrap_or("Без названия").trim().to_string();
        let author = meta["authorName"].as_str().unwrap_or("").trim().to_string();
        let narrator = meta["narratorName"].as_str().unwrap_or("").trim().to_string();
        let duration = item["media"]["duration"].as_f64().unwrap_or(0.0).max(0.0);
        let num_chapters = item["media"]["numChapters"]
            .as_u64()
            .filter(|n| *n > 0)
            .or_else(|| item["media"]["numAudioFiles"].as_u64().filter(|n| *n > 0))
            .or_else(|| item["media"]["numTracks"].as_u64().filter(|n| *n > 0))
            .unwrap_or(1) as usize;
        let has_cover = item["media"]["coverPath"].as_str().is_some_and(|s| !s.is_empty());
        out.push(AbsBook {
            id: id.to_string(),
            title,
            author,
            narrator,
            duration,
            num_chapters,
            cover_url: if has_cover {
                cfg.cover_url(id)
            } else {
                String::new()
            },
        });
    }
    out
}

fn format_chapter_title(raw: &str, idx: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return format!("Глава {}", idx + 1);
    }
    if trimmed.chars().all(|c| c.is_ascii_digit()) {
        return format!("Глава {trimmed}");
    }
    trimmed.to_string()
}

pub fn parse_chapters_from_item(body: &Value) -> Vec<AbsChapter> {
    if let Some(arr) = body["media"]["chapters"].as_array()
        && !arr.is_empty()
    {
        let mut out = Vec::with_capacity(arr.len());
        for (idx, c) in arr.iter().enumerate() {
            let start = c["start"].as_f64().unwrap_or(0.0).max(0.0);
            let end = c["end"].as_f64().unwrap_or(start).max(start);
            let title = format_chapter_title(c["title"].as_str().unwrap_or(""), idx);
            out.push(AbsChapter { title, start, end });
        }
        return out;
    }
    if let Some(files) = body["media"]["audioFiles"].as_array()
        && !files.is_empty()
    {
        let mut out = Vec::with_capacity(files.len());
        let mut offset = 0.0f64;
        for (idx, f) in files.iter().enumerate() {
            let dur = f["duration"].as_f64().unwrap_or(0.0).max(0.0);
            let tag_title = f["metaTags"]["tagTitle"].as_str().unwrap_or("");
            let file_stem = f["metadata"]["filename"]
                .as_str()
                .map(|s| s.rsplit('/').next().unwrap_or(s))
                .map(|s| s.rsplit_once('.').map_or(s, |(stem, _)| stem))
                .unwrap_or("");
            let raw = if !tag_title.trim().is_empty() {
                tag_title
            } else {
                file_stem
            };
            let title = format_chapter_title(raw, idx);
            out.push(AbsChapter {
                title,
                start: offset,
                end: offset + dur,
            });
            offset += dur;
        }
        return out;
    }
    Vec::new()
}

pub async fn fetch_book_chapters(cfg: &AbsConfig, item_id: &str) -> Result<Vec<AbsChapter>, String> {
    let client = http_client()?;
    let resp = client
        .get(format!("{}/api/items/{item_id}?expanded=1", cfg.base_url))
        .header("Authorization", cfg.bearer())
        .send()
        .await
        .map_err(|e| format!("не удалось загрузить главы книги: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("ошибка загрузки глав HTTP {}", resp.status().as_u16()));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|e| format!("ошибка разбора глав книги: {e}"))?;
    Ok(parse_chapters_from_item(&body))
}

pub fn parse_tracks_from_item(cfg: &AbsConfig, item_id: &str, body: &Value) -> Vec<AbsTrack> {
    let mut out = Vec::new();
    let Some(files) = body["media"]["audioFiles"].as_array() else {
        return out;
    };
    let mut offset = 0.0f64;
    for (idx, f) in files.iter().enumerate() {
        let ino = f["ino"].as_str().unwrap_or("");
        if ino.is_empty() {
            continue;
        }
        let dur = f["duration"].as_f64().unwrap_or(0.0).max(0.0);
        let title = f["metadata"]["filename"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(|s| s.rsplit('/').next().unwrap_or(s).to_string())
            .unwrap_or_else(|| format!("Файл {}", idx + 1));
        let url = format!("{}/api/items/{item_id}/file/{ino}", cfg.base_url);
        out.push(AbsTrack {
            title,
            url,
            start_offset: offset,
            duration: dur,
        });
        offset += dur;
    }
    out
}

pub fn parse_tracks_from_play_response(cfg: &AbsConfig, body: &Value) -> (Option<String>, Vec<AbsTrack>, f64, f64) {
    let session_id = body["id"].as_str().filter(|s| !s.is_empty()).map(str::to_string);
    let current_time = body["currentTime"].as_f64().unwrap_or(0.0).max(0.0);
    let total_duration = body["duration"].as_f64().unwrap_or(0.0).max(0.0);
    let mut tracks = Vec::new();
    if let Some(arr) = body["audioTracks"].as_array() {
        let mut offset = 0.0f64;
        for (idx, t) in arr.iter().enumerate() {
            let content_url = t["contentUrl"].as_str().unwrap_or("");
            if content_url.is_empty() {
                continue;
            }
            let dur = t["duration"].as_f64().unwrap_or(0.0).max(0.0);
            let start_offset = t["startOffset"].as_f64().unwrap_or(offset).max(0.0);
            let title = t["title"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| format!("Часть {}", idx + 1));
            tracks.push(AbsTrack {
                title,
                url: cfg.absolute_url(content_url),
                start_offset,
                duration: dur,
            });
            offset = start_offset + dur;
        }
    }
    (session_id, tracks, total_duration, current_time)
}

pub fn track_index_for_time(tracks: &[AbsTrack], global_sec: f64) -> (usize, f64) {
    if tracks.is_empty() {
        return (0, 0.0);
    }
    let t = global_sec.max(0.0);
    for (idx, tr) in tracks.iter().enumerate() {
        let end = tr.start_offset + tr.duration;
        if tr.duration <= 0.0 || t < end || idx + 1 == tracks.len() {
            return (idx, (t - tr.start_offset).max(0.0));
        }
    }
    (0, 0.0)
}

pub async fn fetch_library(cfg: &AbsConfig) -> Result<(String, Vec<AbsBook>), String> {
    let client = http_client()?;
    let resp = client
        .get(format!("{}/api/libraries", cfg.base_url))
        .header("Authorization", cfg.bearer())
        .send()
        .await
        .map_err(|e| format!("не удалось подключиться к Audiobookshelf: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("Audiobookshelf вернул HTTP {}", resp.status().as_u16()));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|e| format!("ошибка ответа /api/libraries: {e}"))?;
    let libs = body["libraries"].as_array().cloned().unwrap_or_default();
    let Some((lib_id, lib_name)) = pick_library_id(&libs, &cfg.library_filter) else {
        return Err("на сервере нет библиотек".into());
    };

    let items_resp = client
        .get(format!("{}/api/libraries/{lib_id}/items?limit=200&sort=media.metadata.title", cfg.base_url))
        .header("Authorization", cfg.bearer())
        .send()
        .await
        .map_err(|e| format!("ошибка загрузки списка книг: {e}"))?;
    if !items_resp.status().is_success() {
        return Err(format!("список книг вернул HTTP {}", items_resp.status().as_u16()));
    }
    let items_body: Value = items_resp
        .json()
        .await
        .map_err(|e| format!("ошибка разбора списка книг: {e}"))?;
    Ok((lib_name, parse_library_items(cfg, &items_body)))
}

pub async fn open_playback(cfg: &AbsConfig, item_id: &str) -> Result<AbsPlaybackPlan, String> {
    let client = http_client()?;
    let progress_time = fetch_progress(cfg, item_id).await.unwrap_or(0.0);

    // Prefer official playback session (registers device & returns direct play contentUrl).
    let play_res = client
        .post(format!("{}/api/items/{item_id}/play", cfg.base_url))
        .header("Authorization", cfg.bearer())
        .json(&json!({
            "deviceInfo": {
                "deviceId": "yajarvis",
                "clientName": "YaJarvis",
                "clientVersion": "0.1.0"
            },
            "forceDirectPlay": true,
            "forceTranscode": false,
            "supportedMimeTypes": [
                "audio/mpeg",
                "audio/mp4",
                "audio/aac",
                "audio/ogg",
                "audio/flac",
                "audio/wav"
            ]
        }))
        .send()
        .await;

    if let Ok(resp) = play_res
        && resp.status().is_success()
        && let Ok(body) = resp.json::<Value>().await
    {
        let (session_id, tracks, total_duration, play_cur) = parse_tracks_from_play_response(cfg, &body);
        if !tracks.is_empty() {
            let cur = if progress_time > 0.0 { progress_time } else { play_cur };
            return Ok(AbsPlaybackPlan {
                session_id,
                tracks,
                total_duration,
                current_time: cur,
            });
        }
    }

    // Fallback: direct item audioFiles endpoints.
    let resp = client
        .get(format!("{}/api/items/{item_id}?expanded=1", cfg.base_url))
        .header("Authorization", cfg.bearer())
        .send()
        .await
        .map_err(|e| format!("не удалось получить книгу: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("ошибка книги HTTP {}", resp.status().as_u16()));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|e| format!("ошибка разбора книги: {e}"))?;
    let tracks = parse_tracks_from_item(cfg, item_id, &body);
    if tracks.is_empty() {
        return Err("в этой книге нет аудиофайлов".into());
    }
    let total_duration = body["media"]["duration"]
        .as_f64()
        .unwrap_or_else(|| tracks.iter().map(|t| t.duration).sum());
    Ok(AbsPlaybackPlan {
        session_id: None,
        tracks,
        total_duration,
        current_time: progress_time,
    })
}

pub fn format_progress_pct(pos: f64, dur: f64, finished: bool) -> Option<String> {
    if finished {
        return Some("прослушано".into());
    }
    if !pos.is_finite() || !dur.is_finite() || dur <= 0.0 || pos < 1.0 {
        return None;
    }
    let pct = (pos / dur * 100.0).clamp(0.0, 99.9);
    if pct < 0.1 {
        Some("0.1%".into())
    } else if pct < 10.0 {
        Some(format!("{pct:.1}%"))
    } else {
        Some(format!("{}%", pct.round() as i64))
    }
}

pub fn encode_cover_data_url(content_type: &str, bytes: &[u8]) -> Option<String> {
    if bytes.is_empty() || bytes.len() > MAX_COVER_BYTES {
        return None;
    }
    let mime = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if !mime.starts_with("image/") {
        return None;
    }
    let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
    Some(format!("data:{mime};base64,{b64}"))
}

pub async fn fetch_cover_data_url(cfg: &AbsConfig, item_id: &str) -> Option<String> {
    let client = http_client().ok()?;
    let resp = client
        .get(cfg.cover_thumb_url(item_id))
        .header("Authorization", cfg.bearer())
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let ct = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    if resp.content_length().is_some_and(|n| n as usize > MAX_COVER_BYTES) {
        return None;
    }
    let bytes = resp.bytes().await.ok()?;
    encode_cover_data_url(&ct, &bytes)
}

pub async fn fetch_all_progress(cfg: &AbsConfig) -> HashMap<String, (f64, bool)> {
    let mut out = HashMap::new();
    let Ok(client) = http_client() else {
        return out;
    };
    let Ok(resp) = client
        .get(format!("{}/api/me", cfg.base_url))
        .header("Authorization", cfg.bearer())
        .send()
        .await
    else {
        return out;
    };
    if !resp.status().is_success() {
        return out;
    }
    let Ok(body) = resp.json::<Value>().await else {
        return out;
    };
    if let Some(arr) = body["mediaProgress"].as_array() {
        for p in arr {
            if let Some(id) = p["libraryItemId"].as_str().filter(|s| !s.is_empty()) {
                let cur = p["currentTime"].as_f64().unwrap_or(0.0).max(0.0);
                let fin = p["isFinished"].as_bool().unwrap_or(false);
                out.insert(id.to_string(), (cur, fin));
            }
        }
    }
    out
}

pub async fn fetch_progress(cfg: &AbsConfig, item_id: &str) -> Option<f64> {
    let client = http_client().ok()?;
    let resp = client
        .get(format!("{}/api/me/progress/{item_id}", cfg.base_url))
        .header("Authorization", cfg.bearer())
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let body: Value = resp.json().await.ok()?;
    if body["isFinished"].as_bool().unwrap_or(false) {
        return Some(0.0);
    }
    body["currentTime"].as_f64().map(|t| t.max(0.0))
}

pub async fn sync_progress(
    cfg: &AbsConfig,
    item_id: &str,
    session_id: Option<&str>,
    current_time: f64,
    duration: f64,
    finished: bool,
) {
    let Ok(client) = http_client() else { return };
    let clean_cur = current_time.max(0.0);
    let ratio = if duration > 0.0 {
        (clean_cur / duration).clamp(0.0, 1.0)
    } else {
        0.0
    };
    if let Some(sid) = session_id {
        let _ = client
            .post(format!("{}/api/session/{sid}/sync", cfg.base_url))
            .header("Authorization", cfg.bearer())
            .json(&json!({
                "currentTime": clean_cur,
                "duration": duration.max(0.0)
            }))
            .send()
            .await;
    }
    // PATCH progress after session sync so Audiobookshelf 3.x stores the exact ratio.
    let _ = client
        .patch(format!("{}/api/me/progress/{item_id}", cfg.base_url))
        .header("Authorization", cfg.bearer())
        .json(&json!({
            "currentTime": clean_cur,
            "duration": duration.max(0.0),
            "progress": if finished { 1.0 } else { ratio },
            "isFinished": finished
        }))
        .send()
        .await;
}

pub async fn close_session(cfg: &AbsConfig, session_id: &str, current_time: f64, duration: f64) {
    let Ok(client) = http_client() else { return };
    let _ = client
        .post(format!("{}/api/session/{session_id}/close", cfg.base_url))
        .header("Authorization", cfg.bearer())
        .json(&json!({
            "currentTime": current_time.max(0.0),
            "duration": duration.max(0.0)
        }))
        .send()
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn picks_matching_or_first_book_library() {
        let libs = vec![
            json!({"id": "p1", "name": "Подкасты", "mediaType": "podcast"}),
            json!({"id": "b1", "name": "Книги", "mediaType": "book"}),
        ];
        assert_eq!(pick_library_id(&libs, ""), Some(("b1".into(), "Книги".into())));
        assert_eq!(pick_library_id(&libs, "подкасты"), Some(("p1".into(), "Подкасты".into())));
    }

    #[test]
    fn maps_global_time_to_chapter_track() {
        let tracks = vec![
            AbsTrack { title: "1".into(), url: "u1".into(), start_offset: 0.0, duration: 100.0 },
            AbsTrack { title: "2".into(), url: "u2".into(), start_offset: 100.0, duration: 200.0 },
        ];
        assert_eq!(track_index_for_time(&tracks, 42.0), (0, 42.0));
        assert_eq!(track_index_for_time(&tracks, 135.5), (1, 35.5));
        assert_eq!(track_index_for_time(&tracks, 999.0), (1, 899.0));
    }

    #[test]
    fn parses_play_response_urls() {
        let cfg = AbsConfig::from_settings("http://192.168.1.10:13378/", "tok", "").unwrap();
        let body = json!({
            "id": "sess-1",
            "currentTime": 12.5,
            "duration": 300.0,
            "audioTracks": [
                { "title": "Ch 1", "contentUrl": "/s/item/abc/ch1.mp3", "startOffset": 0.0, "duration": 300.0 }
            ]
        });
        let (sid, tracks, dur, cur) = parse_tracks_from_play_response(&cfg, &body);
        assert_eq!(sid.as_deref(), Some("sess-1"));
        assert_eq!(dur, 300.0);
        assert_eq!(cur, 12.5);
        assert_eq!(tracks[0].url, "http://192.168.1.10:13378/s/item/abc/ch1.mp3");
    }

    #[test]
    fn parses_chapters_and_audio_files_fallback() {
        let with_ch = json!({
            "media": {
                "chapters": [
                    { "id": 0, "start": 0, "end": 120, "title": "01" },
                    { "id": 1, "start": 120, "end": 300, "title": "Эпилог" }
                ]
            }
        });
        let ch = parse_chapters_from_item(&with_ch);
        assert_eq!(ch.len(), 2);
        assert_eq!(ch[0].title, "Глава 01");
        assert_eq!(ch[0].duration(), 120.0);
        assert_eq!(ch[1].title, "Эпилог");

        let only_files = json!({
            "media": {
                "chapters": [],
                "audioFiles": [
                    { "duration": 60.0, "metadata": { "filename": "01.mp3" }, "metaTags": {} },
                    { "duration": 90.0, "metadata": { "filename": "02.mp3" }, "metaTags": { "tagTitle": "Встреча" } }
                ]
            }
        });
        let af = parse_chapters_from_item(&only_files);
        assert_eq!(af.len(), 2);
        assert_eq!(af[0].title, "Глава 01");
        assert_eq!(af[0].start, 0.0);
        assert_eq!(af[1].title, "Встреча");
        assert_eq!(af[1].start, 60.0);
    }

    #[test]
    fn formats_overall_book_progress_percentage() {
        assert_eq!(format_progress_pct(0.0, 1000.0, false), None);
        assert_eq!(format_progress_pct(0.5, 80000.0, false), None);
        assert_eq!(format_progress_pct(15.0, 80676.0, false).as_deref(), Some("0.1%"));
        assert_eq!(format_progress_pct(1233.7, 80676.2, false).as_deref(), Some("1.5%"));
        assert_eq!(format_progress_pct(40338.0, 80676.0, false).as_deref(), Some("50%"));
        assert_eq!(format_progress_pct(80676.0, 80676.0, true).as_deref(), Some("прослушано"));
    }

    #[test]
    fn builds_cover_url_without_exposing_token() {
        let cfg = AbsConfig::from_settings("http://192.168.1.10:13378/", "secret-token", "").unwrap();
        let url = cfg.cover_url("book-123");
        assert_eq!(url, "http://192.168.1.10:13378/api/items/book-123/cover");
        assert!(!url.contains("token"));
    }

    #[test]
    fn encodes_cover_image_as_data_url_with_safety_checks() {
        let ok = encode_cover_data_url("image/webp; charset=utf-8", b"abc").unwrap();
        assert_eq!(ok, "data:image/webp;base64,YWJj");
        assert!(encode_cover_data_url("text/html", b"<script>").is_none());
        assert!(encode_cover_data_url("image/png", &[]).is_none());
        assert!(encode_cover_data_url("image/png", &vec![0u8; MAX_COVER_BYTES + 1]).is_none());
    }
}
