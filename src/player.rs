//! Seekable streaming audio player for audiobooks (`music.pcm` + ALSA/mini1-pcm fallback).
use crate::http_source::HttpRangeSource;
use base64::{Engine, engine::general_purpose::STANDARD as B64};
use jarvis_plugin_sdk::{json, process::HostLink};
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use symphonia::core::{
    audio::SampleBuffer,
    codecs::{CODEC_TYPE_NULL, DecoderOptions},
    formats::{FormatOptions, SeekMode, SeekTo},
    io::MediaSourceStream,
    meta::MetadataOptions,
    probe::Hint,
    units::Time,
};
use tokio::io::AsyncWriteExt;

const OUT_RATE: usize = 48_000;
const FRAME_SAMPLES: usize = 960; // 20 ms @ 48 kHz
const FRAME_BYTES: usize = FRAME_SAMPLES * 4;
const BYTES_PER_SEC: f64 = (OUT_RATE * 4) as f64;

pub enum PlayOutcome {
    Finished,
    Cancelled,
    Error(String),
}

pub fn mini1_helper(data_dir: &Path) -> Option<PathBuf> {
    let mut candidates = Vec::new();
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        candidates.push(dir.join("mini1-pcm"));
    }
    candidates.push(data_dir.join("mini1-pcm"));
    if let Some(parent) = data_dir.parent() {
        candidates.push(parent.join("mini1-pcm"));
    }
    candidates.into_iter().find(|p| p.is_file())
}

fn downmix(src: &[u8], out: &mut Vec<u8>) {
    out.clear();
    out.reserve(src.len() / 2);
    for frame in src.chunks_exact(4) {
        let l = i32::from(i16::from_le_bytes([frame[0], frame[1]]));
        let r = i32::from(i16::from_le_bytes([frame[2], frame[3]]));
        out.extend_from_slice(&(((l + r) / 2) as i16).to_le_bytes());
    }
}

fn output_command(helper: Option<&Path>, device: Option<&str>) -> tokio::process::Command {
    let path_env = std::env::var("PATH").unwrap_or_default();
    match (device, helper) {
        (Some(dev), _) => {
            let aplay = if Path::new("/usr/bin/aplay").exists() {
                "/usr/bin/aplay"
            } else {
                "aplay"
            };
            let mut cmd = tokio::process::Command::new(aplay);
            cmd.env("PATH", path_env).args([
                "-q", "-D", dev, "-t", "raw", "-f", "S16_LE", "-r", "48000", "-c", "2",
            ]);
            cmd
        }
        (None, Some(path)) => {
            let mut cmd = tokio::process::Command::new(path);
            cmd.env("PATH", path_env)
                .env("LD_LIBRARY_PATH", "/system/vendor/quasar/libs")
                .arg("48000");
            cmd
        }
        (None, None) => {
            let aplay = if Path::new("/usr/bin/aplay").exists() {
                "/usr/bin/aplay"
            } else {
                "aplay"
            };
            let mut cmd = tokio::process::Command::new(aplay);
            cmd.env("PATH", path_env).args([
                "-q", "-D", "default", "-t", "raw", "-f", "S16_LE", "-r", "48000", "-c", "2",
            ]);
            cmd
        }
    }
}

struct Aplay(Option<tokio::process::Child>);

impl Drop for Aplay {
    fn drop(&mut self) {
        let Some(mut child) = self.0.take() else {
            return;
        };
        if child.id().is_none() {
            return;
        }
        #[cfg(unix)]
        if let Some(pid) = child.id() {
            unsafe { libc::kill(pid as libc::pid_t, libc::SIGINT) };
        }
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move {
                if tokio::time::timeout(Duration::from_secs(1), child.wait())
                    .await
                    .is_err()
                {
                    let _ = child.kill().await;
                }
            });
        }
    }
}

struct RoomOutput {
    host: HostLink,
    active: bool,
    paced: bool,
    probe: Option<Instant>,
    first: bool,
    logged_ok: bool,
    device: Option<String>,
    available: bool,
}

impl RoomOutput {
    fn new(host: HostLink) -> Self {
        Self {
            host,
            active: false,
            paced: true,
            probe: Some(Instant::now()),
            first: true,
            logged_ok: false,
            device: None,
            available: true,
        }
    }

    async fn route(&mut self, pcm: &[u8]) -> Option<Vec<u8>> {
        if !self.available {
            return None;
        }
        if !self.active && (pcm.is_empty() || self.probe.is_none_or(|t| t > Instant::now())) {
            return None;
        }
        let params = json!({"first": self.first, "pcm": B64.encode(pcm)});
        self.first = false;
        let reply = match self
            .host
            .call("music.pcm", params, Duration::from_secs(2))
            .await
        {
            Ok(v) => {
                if !self.logged_ok {
                    self.logged_ok = true;
                    eprintln!(
                        "audiobooks: music.pcm active={:?} paced={:?} device={:?}",
                        v.get("active"),
                        v.get("paced"),
                        v.get("device")
                    );
                }
                v
            }
            Err(err) => {
                let low = err.to_lowercase();
                if low.contains("недоступ")
                    || low.contains("запрещ")
                    || low.contains("unknown")
                    || low.contains("permission")
                {
                    eprintln!("audiobooks: music.pcm unavailable ({err}), using ALSA fallback");
                    self.available = false;
                    return None;
                }
                self.active = false;
                self.probe = Some(Instant::now() + Duration::from_secs(3));
                return None;
            }
        };
        let active = reply["active"].as_bool().unwrap_or(false);
        self.active = active;
        self.paced = reply["paced"].as_bool().unwrap_or(true);
        self.device = reply["device"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        self.probe = if active {
            None
        } else {
            Some(Instant::now() + Duration::from_secs(2))
        };
        if !active {
            return None;
        }
        reply["pcm"].as_str().and_then(|s| B64.decode(s).ok())
    }
}

fn hint_for(url: &str, content_type: Option<&str>) -> Hint {
    let mut hint = Hint::new();
    if let Some(ct) = content_type {
        let low = ct.to_ascii_lowercase();
        if low.contains("mpeg") || low.contains("mp3") {
            hint.with_extension("mp3");
        } else if low.contains("aac") {
            hint.with_extension("aac");
        } else if low.contains("mp4") || low.contains("m4a") || low.contains("m4b") {
            hint.with_extension("m4a");
        } else if low.contains("ogg") || low.contains("vorbis") {
            hint.with_extension("ogg");
        } else if low.contains("flac") {
            hint.with_extension("flac");
        } else if low.contains("wav") {
            hint.with_extension("wav");
        }
        hint.mime_type(ct.split(';').next().unwrap_or(ct).trim());
    }
    let path = url.split(['?', '#']).next().unwrap_or(url).to_ascii_lowercase();
    if path.ends_with(".mp3") {
        hint.with_extension("mp3");
    } else if path.ends_with(".m4b") || path.ends_with(".m4a") || path.ends_with(".mp4") {
        hint.with_extension("m4a");
    } else if path.ends_with(".aac") || path.ends_with(".aacp") {
        hint.with_extension("aac");
    } else if path.ends_with(".ogg") || path.ends_with(".oga") {
        hint.with_extension("ogg");
    } else if path.ends_with(".flac") {
        hint.with_extension("flac");
    } else if path.ends_with(".wav") {
        hint.with_extension("wav");
    }
    hint
}

struct PcmChunk {
    bytes: Vec<u8>,
    pos_sec: f64,
}

fn secs_to_time(secs: f64) -> Time {
    let clamped = secs.max(0.0);
    let whole = clamped.floor() as u64;
    let frac = clamped - whole as f64;
    Time::new(whole, frac)
}

#[allow(clippy::too_many_arguments)]
fn decode_thread(
    url: String,
    auth_header: Option<String>,
    start_pos: f64,
    pcm_tx: tokio::sync::mpsc::Sender<PcmChunk>,
    seek_rx: Arc<std::sync::Mutex<Option<f64>>>,
    cancel: Arc<AtomicBool>,
    on_duration: Arc<dyn Fn(f64) + Send + Sync>,
) -> Result<bool, String> {
    let source = HttpRangeSource::open(&url, auth_header, cancel.clone())?;
    let hint = hint_for(&url, source.content_type.as_deref());
    let mss = MediaSourceStream::new(Box::new(source), Default::default());
    let probed = symphonia::default::get_probe()
        .format(
            &hint,
            mss,
            &FormatOptions::default(),
            &MetadataOptions::default(),
        )
        .map_err(|e| format!("не удалось распознать формат книги: {e}"))?;

    let mut format = probed.format;
    let track = format
        .tracks()
        .iter()
        .find(|t| t.codec_params.codec != CODEC_TYPE_NULL)
        .ok_or("в файле нет аудиодорожки")?;
    let track_id = track.id;
    let time_base = track.codec_params.time_base;
    let dur_sec = match (track.codec_params.n_frames, track.codec_params.sample_rate) {
        (Some(n), Some(r)) if r > 0 => n as f64 / r as f64,
        _ => 0.0,
    };
    if dur_sec > 0.0 {
        on_duration(dur_sec);
    }

    let mut decoder = symphonia::default::get_codecs()
        .make(&track.codec_params, &DecoderOptions::default())
        .map_err(|e| format!("не удалось создать декодер: {e}"))?;

    eprintln!(
        "audiobooks: decoder ready codec={:?} rate={:?} ch={:?} dur={dur_sec:.1}s start={start_pos:.1}s",
        track.codec_params.codec,
        track.codec_params.sample_rate,
        track.codec_params.channels.map(|c| c.count())
    );

    let mut cur_pos = 0.0f64;
    if start_pos > 0.5 {
        let target = if dur_sec > 0.0 {
            start_pos.min((dur_sec - 1.0).max(0.0))
        } else {
            start_pos
        };
        if let Ok(seeked) = format.seek(
            SeekMode::Coarse,
            SeekTo::Time {
                time: secs_to_time(target),
                track_id: Some(track_id),
            },
        ) {
            decoder.reset();
            if let Some(tb) = time_base {
                let t = tb.calc_time(seeked.actual_ts);
                cur_pos = t.seconds as f64 + t.frac;
            } else {
                cur_pos = target;
            }
            eprintln!("audiobooks: resumed at {cur_pos:.1}s (requested {target:.1}s)");
        } else {
            eprintln!("audiobooks: server/format does not support seeking to {target:.1}s");
        }
    }

    let mut sample_buf: Option<SampleBuffer<f32>> = None;
    let mut out_bytes = Vec::with_capacity(FRAME_BYTES);
    let mut src_pos: f64 = 0.0;
    let mut last_l: f32 = 0.0;
    let mut last_r: f32 = 0.0;
    let mut have_prev = false;
    let mut reached_eof = false;

    while !cancel.load(Ordering::Relaxed) {
        if let Some(target_req) = seek_rx.lock().unwrap().take() {
            let target = if dur_sec > 0.0 {
                target_req.clamp(0.0, (dur_sec - 0.5).max(0.0))
            } else {
                target_req.max(0.0)
            };
            if let Ok(seeked) = format.seek(
                SeekMode::Coarse,
                SeekTo::Time {
                    time: secs_to_time(target),
                    track_id: Some(track_id),
                },
            ) {
                decoder.reset();
                out_bytes.clear();
                src_pos = 0.0;
                have_prev = false;
                cur_pos = if let Some(tb) = time_base {
                    let t = tb.calc_time(seeked.actual_ts);
                    t.seconds as f64 + t.frac
                } else {
                    target
                };
                eprintln!("audiobooks: seeked to {cur_pos:.1}s");
            }
        }

        let packet = match format.next_packet() {
            Ok(p) => p,
            Err(symphonia::core::errors::Error::ResetRequired) => {
                decoder.reset();
                continue;
            }
            Err(symphonia::core::errors::Error::IoError(err))
                if err.kind() == std::io::ErrorKind::UnexpectedEof =>
            {
                reached_eof = true;
                break;
            }
            Err(_) => continue,
        };
        if packet.track_id() != track_id {
            continue;
        }
        if let Some(tb) = time_base {
            let t = tb.calc_time(packet.ts());
            let ts = t.seconds as f64 + t.frac;
            if ts >= 0.0 && ts.is_finite() {
                cur_pos = ts;
            }
        }
        let decoded = match decoder.decode(&packet) {
            Ok(d) => d,
            Err(_) => continue,
        };
        let spec = *decoded.spec();
        let src_rate = spec.rate as f64;
        let ch = spec.channels.count().max(1);
        let frames = decoded.frames();
        if frames == 0 || src_rate <= 0.0 {
            continue;
        }
        let buf = sample_buf.get_or_insert_with(|| {
            SampleBuffer::<f32>::new(decoded.capacity() as u64, spec)
        });
        if buf.capacity() < frames * ch {
            *buf = SampleBuffer::<f32>::new((frames * ch) as u64, spec);
        }
        buf.copy_interleaved_ref(decoded);
        let samples = buf.samples();

        let step = src_rate / OUT_RATE as f64;
        let mut cursor = src_pos;
        while (cursor as usize) < frames {
            if cancel.load(Ordering::Relaxed) {
                return Ok(false);
            }
            let i0 = cursor as usize;
            let frac = (cursor - i0 as f64) as f32;
            let l0 = samples[i0 * ch];
            let r0 = if ch > 1 { samples[i0 * ch + 1] } else { l0 };
            let (l, r) = if i0 == 0 && have_prev {
                (last_l + (l0 - last_l) * frac, last_r + (r0 - last_r) * frac)
            } else if i0 + 1 < frames {
                let l1 = samples[(i0 + 1) * ch];
                let r1 = if ch > 1 { samples[(i0 + 1) * ch + 1] } else { l1 };
                (l0 + (l1 - l0) * frac, r0 + (r1 - r0) * frac)
            } else {
                (l0, r0)
            };
            let sl = (l.clamp(-1.0, 1.0) * 32767.0).round() as i16;
            let sr = (r.clamp(-1.0, 1.0) * 32767.0).round() as i16;
            out_bytes.extend_from_slice(&sl.to_le_bytes());
            out_bytes.extend_from_slice(&sr.to_le_bytes());
            if out_bytes.len() == FRAME_BYTES {
                let chunk = PcmChunk {
                    bytes: std::mem::replace(&mut out_bytes, Vec::with_capacity(FRAME_BYTES)),
                    pos_sec: cur_pos + (i0 as f64 / src_rate),
                };
                if pcm_tx.blocking_send(chunk).is_err() {
                    return Ok(false);
                }
            }
            cursor += step;
        }
        src_pos = cursor - frames as f64;
        last_l = samples[(frames - 1) * ch];
        last_r = if ch > 1 {
            samples[(frames - 1) * ch + 1]
        } else {
            last_l
        };
        have_prev = true;
    }
    Ok(reached_eof && !cancel.load(Ordering::Relaxed))
}

#[allow(clippy::too_many_arguments)]
pub async fn play_url(
    url: String,
    auth_header: Option<String>,
    start_pos: f64,
    host: HostLink,
    helper: Option<PathBuf>,
    cancel: Arc<AtomicBool>,
    seek_req: Arc<std::sync::Mutex<Option<f64>>>,
    volume: impl Fn() -> f32 + Send + 'static,
    on_duration: Arc<dyn Fn(f64) + Send + Sync>,
    on_progress: impl Fn(f64) + Send + 'static,
    on_ready: impl Fn() + Send + 'static,
) -> PlayOutcome {
    let (pcm_tx, mut pcm_rx) = tokio::sync::mpsc::channel::<PcmChunk>(32);
    let dec_cancel = cancel.clone();
    let dec_task = tokio::task::spawn_blocking(move || {
        decode_thread(url, auth_header, start_pos, pcm_tx, seek_req, dec_cancel, on_duration)
    });

    let mut output = RoomOutput::new(host);
    let mut player: Option<Aplay> = None;
    let mut stdin: Option<tokio::process::ChildStdin> = None;
    let mut current_device: Option<String> = None;
    let mut mixed = Vec::new();
    let mut gain = volume();
    let lead = Duration::from_millis(350);
    let mut next_write = Instant::now();
    let mut announced = false;

    while !cancel.load(Ordering::Relaxed) {
        let Some(mut chunk) = pcm_rx.recv().await else {
            break;
        };
        if !announced {
            announced = true;
            eprintln!("audiobooks: first PCM frame ready");
            on_ready();
        }
        let target_gain = volume();
        gain = if target_gain < gain {
            target_gain
        } else {
            gain + (target_gain - gain) * 0.1
        };
        if (gain - 1.0).abs() > 0.005 {
            for sample in chunk.bytes.chunks_exact_mut(2) {
                let s = i16::from_le_bytes([sample[0], sample[1]]) as f32 * gain;
                let clamped = s.round().clamp(-32767.0, 32767.0) as i16;
                sample.copy_from_slice(&clamped.to_le_bytes());
            }
        }
        if !(output.active && output.paced) {
            if let Some(deadline) = next_write.checked_sub(lead) {
                tokio::time::sleep_until(deadline.into()).await;
            }
        }
        let local = output.route(&chunk.bytes).await;
        if player.is_none() || current_device != output.device {
            let _ = stdin.take();
            let _ = player.take();
            let child = match output_command(helper.as_deref(), output.device.as_deref())
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()
            {
                Ok(c) => c,
                Err(e) => return PlayOutcome::Error(format!("не удалось запустить вывод звука: {e}")),
            };
            let mut guard = Aplay(Some(child));
            stdin = guard.0.as_mut().and_then(|c| c.stdin.take());
            if stdin.is_none() {
                return PlayOutcome::Error("нет stdin аудиовыхода".into());
            }
            player = Some(guard);
            current_device = output.device.clone();
        }
        let mono = helper.is_some() && current_device.is_none();
        let bytes = local.as_deref().unwrap_or(&chunk.bytes);
        if let Some(pipe) = stdin.as_mut() {
            let write_result = if mono {
                downmix(bytes, &mut mixed);
                tokio::time::timeout(Duration::from_secs(3), pipe.write_all(&mixed)).await
            } else {
                tokio::time::timeout(Duration::from_secs(3), pipe.write_all(bytes)).await
            };
            if !matches!(write_result, Ok(Ok(()))) {
                return PlayOutcome::Error("ошибка записи в ALSA".into());
            }
        }
        if output.active && output.paced {
            next_write = Instant::now();
        } else {
            next_write = next_write.max(Instant::now())
                + Duration::from_secs_f64(chunk.bytes.len() as f64 / BYTES_PER_SEC);
        }
        on_progress(chunk.pos_sec);
    }

    drop(stdin);
    drop(player);
    if cancel.load(Ordering::Relaxed) {
        return PlayOutcome::Cancelled;
    }
    match dec_task.await {
        Ok(Ok(true)) => PlayOutcome::Finished,
        Ok(Ok(false)) => PlayOutcome::Cancelled,
        Ok(Err(e)) => PlayOutcome::Error(e),
        Err(_) => PlayOutcome::Cancelled,
    }
}
