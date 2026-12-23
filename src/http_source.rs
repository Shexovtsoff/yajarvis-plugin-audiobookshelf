//! Seekable HTTP Range MediaSource for `symphonia` (runs inside `spawn_blocking`).
//! Enables instant resume and seeking inside large remote MP3/M4B/M4A/Ogg/FLAC files
//! without downloading the whole audiobook to speaker storage.
use reqwest::blocking::{Client, Response};
use reqwest::header::{ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, RANGE};
use std::{
    io::{self, Read, Seek, SeekFrom},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use symphonia::core::io::MediaSource;

const USER_AGENT: &str = "YaJarvisAudiobooks/0.1";
const FORWARD_SKIP_LIMIT: u64 = 64 * 1024;

pub struct HttpRangeSource {
    client: Client,
    url: String,
    auth_header: Option<String>,
    resp: Option<Response>,
    pos: u64,
    total_len: Option<u64>,
    seekable: bool,
    pub content_type: Option<String>,
    cancel: Arc<AtomicBool>,
}

fn parse_content_range_total(header: &str) -> Option<u64> {
    // e.g. "bytes 0-1023/123456"
    let slash = header.rfind('/')?;
    let total = header[slash + 1..].trim();
    if total == "*" {
        return None;
    }
    total.parse::<u64>().ok()
}

impl HttpRangeSource {
    pub fn open(url: &str, auth_header: Option<String>, cancel: Arc<AtomicBool>) -> Result<Self, String> {
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(12))
            .timeout(Duration::from_secs(600))
            .user_agent(USER_AGENT)
            .build()
            .map_err(|e| format!("ошибка HTTP-клиента: {e}"))?;

        let mut req = client.get(url).header(RANGE, "bytes=0-");
        if let Some(ref auth) = auth_header {
            req = req.header(reqwest::header::AUTHORIZATION, auth);
        }
        let resp = req
            .send()
            .map_err(|e| format!("не удалось подключиться к книге: {e}"))?;

        let status = resp.status();
        if !status.is_success() {
            return Err(format!("сервер вернул HTTP {}", status.as_u16()));
        }
        let headers = resp.headers();
        let content_type = headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);

        let (seekable, total_len) = if status == reqwest::StatusCode::PARTIAL_CONTENT {
            let total = headers
                .get(CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_content_range_total)
                .or_else(|| {
                    headers
                        .get(CONTENT_LENGTH)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.trim().parse().ok())
                });
            (total.is_some(), total)
        } else {
            let accepts = headers
                .get(ACCEPT_RANGES)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|s| s.to_ascii_lowercase().contains("bytes"));
            let total = headers
                .get(CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse().ok());
            (accepts && total.is_some(), total)
        };

        Ok(Self {
            client,
            url: url.to_string(),
            auth_header,
            resp: Some(resp),
            pos: 0,
            total_len,
            seekable,
            content_type,
            cancel,
        })
    }

    fn reconnect_at(&mut self, offset: u64) -> io::Result<()> {
        if self.cancel.load(Ordering::Relaxed) {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        let mut req = self
            .client
            .get(&self.url)
            .header(RANGE, format!("bytes={offset}-"));
        if let Some(ref auth) = self.auth_header {
            req = req.header(reqwest::header::AUTHORIZATION, auth);
        }
        let resp = req
            .send()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;
        if resp.status() != reqwest::StatusCode::PARTIAL_CONTENT
            && !(offset == 0 && resp.status().is_success())
        {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("HTTP {}", resp.status().as_u16()),
            ));
        }
        self.resp = Some(resp);
        self.pos = offset;
        Ok(())
    }
}

impl Read for HttpRangeSource {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.cancel.load(Ordering::Relaxed) {
            return Ok(0);
        }
        if self.resp.is_none() {
            if !self.seekable {
                return Ok(0);
            }
            self.reconnect_at(self.pos)?;
        }
        let Some(resp) = self.resp.as_mut() else {
            return Ok(0);
        };
        match resp.read(buf) {
            Ok(n) => {
                self.pos += n as u64;
                Ok(n)
            }
            Err(e) => {
                if self.cancel.load(Ordering::Relaxed) {
                    return Ok(0);
                }
                // One transparent retry at the exact byte offset for long audiobooks.
                if self.seekable
                    && self
                        .total_len
                        .is_none_or(|len| self.pos < len)
                {
                    let retry_pos = self.pos;
                    if self.reconnect_at(retry_pos).is_ok()
                        && let Some(r2) = self.resp.as_mut()
                    {
                        let n = r2.read(buf)?;
                        self.pos += n as u64;
                        return Ok(n);
                    }
                }
                Err(e)
            }
        }
    }
}

impl Seek for HttpRangeSource {
    fn seek(&mut self, style: SeekFrom) -> io::Result<u64> {
        let target: i128 = match style {
            SeekFrom::Start(n) => n as i128,
            SeekFrom::Current(delta) => self.pos as i128 + delta as i128,
            SeekFrom::End(delta) => {
                let len = self
                    .total_len
                    .ok_or_else(|| io::Error::new(io::ErrorKind::Unsupported, "unknown length"))?;
                len as i128 + delta as i128
            }
        };
        if target < 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "negative seek"));
        }
        let target = target as u64;
        if let Some(len) = self.total_len
            && target > len
        {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "seek past end",
            ));
        }
        if target == self.pos {
            return Ok(self.pos);
        }
        // Small forward skips read locally without reopening the HTTP socket.
        if target > self.pos && target - self.pos <= FORWARD_SKIP_LIMIT {
            let mut rem = (target - self.pos) as usize;
            let mut scratch = [0u8; 4096];
            while rem > 0 {
                if self.cancel.load(Ordering::Relaxed) {
                    return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
                }
                let want = rem.min(scratch.len());
                let n = self.read(&mut scratch[..want])?;
                if n == 0 {
                    break;
                }
                rem -= n;
            }
            return Ok(self.pos);
        }
        if !self.seekable {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "server does not support HTTP Range",
            ));
        }
        self.reconnect_at(target)?;
        Ok(self.pos)
    }
}

impl MediaSource for HttpRangeSource {
    fn is_seekable(&self) -> bool {
        self.seekable
    }

    fn byte_len(&self) -> Option<u64> {
        self.total_len
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_content_range_headers() {
        assert_eq!(parse_content_range_total("bytes 0-1023/456789"), Some(456789));
        assert_eq!(parse_content_range_total("bytes 100-199/*"), None);
        assert_eq!(parse_content_range_total("invalid"), None);
    }
}
