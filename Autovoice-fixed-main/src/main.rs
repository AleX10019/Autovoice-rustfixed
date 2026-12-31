use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, VecDeque},
    env,
    sync::Arc,
    time::Duration,
};
use tokio::{sync::Mutex, time::Instant};
use tokio_tungstenite::{connect_async, tungstenite::Message};

const DEFAULT_WATCH_USER_IDS: &str = "788341457467211776";
const WATCH_USER_ID_VARS: [&str; 3] = ["WATCH_USER_IDS", "TARGET_USER_IDS", "TARGET_USER_ID"];

const SETTLE: Duration = Duration::from_secs(2);
const REJOIN_DELAY: Duration = Duration::from_secs(3);
const RETRY_DELAY: Duration = Duration::from_secs(10);
const WATCH_SPACING: Duration = Duration::from_millis(750);
const MAX_ATTEMPTS: u32 = 3;
const MAX_UNAUTHORIZED: u32 = 2;

#[derive(Clone)]
struct AccountConfig {
    index: usize,
    token: String,
    guild_id: String,
    channel_id: String,
    self_mute: bool,
    self_deaf: bool,
    self_video: bool,
    watch_user_ids: Vec<String>,
}

#[derive(Default)]
struct StreamState {
    target_streaming: bool,
    is_watching: bool,
    confirmed: bool,
    attempts: u32,
    unauthorized: u32,
    gave_up: bool,
    retry_at: Option<Instant>,
}

impl StreamState {
    fn reset(&mut self) {
        *self = StreamState {
            target_streaming: self.target_streaming,
            ..StreamState::default()
        };
    }

    fn confirm(&mut self) {
        self.confirmed = true;
        self.attempts = 0;
        self.unauthorized = 0;
        self.retry_at = None;
    }

    fn give_up(&mut self) {
        self.is_watching = false;
        self.confirmed = false;
        self.gave_up = true;
        self.retry_at = None;
    }
}

fn parse_user_ids(raw: &str) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    for id in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if !ids.iter().any(|known| known == id) {
            ids.push(id.to_string());
        }
    }
    ids
}

fn load_watch_user_ids() -> Vec<String> {
    WATCH_USER_ID_VARS
        .iter()
        .filter_map(|key| env::var(key).ok())
        .map(|raw| parse_user_ids(&raw))
        .find(|ids| !ids.is_empty())
        .unwrap_or_else(|| parse_user_ids(DEFAULT_WATCH_USER_IDS))
}

fn stream_key(cfg: &AccountConfig, user_id: &str) -> String {
    format!("guild:{}:{}:{}", cfg.guild_id, cfg.channel_id, user_id)
}

/// Opcode 20 = STREAM_WATCH, opcode 19 = STREAM_DELETE (người xem rời stream).
fn stream_payload(cfg: &AccountConfig, op: u8, user_id: &str) -> String {
    json!({ "op": op, "d": { "stream_key": stream_key(cfg, user_id) } }).to_string()
}

fn parse_bool_env(key: &str, default: bool) -> bool {
    match env::var(key) {
        Ok(val) => matches!(val.trim().to_lowercase().as_str(), "1" | "true" | "yes" | "on"),
        Err(_) => default,
    }
}

fn load_configs() -> Vec<AccountConfig> {
    let self_mute = parse_bool_env("SELF_MUTE", true);
    let self_deaf = parse_bool_env("SELF_DEAF", true);
    let self_video = parse_bool_env("SELF_VIDEO", false);
    let watch_user_ids = load_watch_user_ids();

    // Hỗ trợ cấu hình nhiều tài khoản phân tách bằng dấu phẩy (DISCORD_TOKENS, GUILD_IDS, VOICE_CHANNEL_IDS)
    if let (Ok(tokens), Ok(guilds), Ok(channels)) = (
        env::var("DISCORD_TOKENS"),
        env::var("GUILD_IDS"),
        env::var("VOICE_CHANNEL_IDS"),
    ) {
        let t_list: Vec<&str> = tokens.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
        let g_list: Vec<&str> = guilds.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
        let c_list: Vec<&str> = channels.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();

        if !t_list.is_empty() && t_list.len() == g_list.len() && g_list.len() == c_list.len() {
            return t_list
                .into_iter()
                .zip(g_list)
                .zip(c_list)
                .enumerate()
                .map(|(i, ((token, guild_id), channel_id))| AccountConfig {
                    index: i + 1,
                    token: token.to_string(),
                    guild_id: guild_id.to_string(),
                    channel_id: channel_id.to_string(),
                    self_mute,
                    self_deaf,
                    self_video,
                    watch_user_ids: watch_user_ids.clone(),
                })
                .collect();
        }
    }

    // Mặc định: cấu hình 1 tài khoản (DISCORD_TOKEN, GUILD_ID, VOICE_CHANNEL_ID)
    let token = env::var("DISCORD_TOKEN").expect("Thiếu biến môi trường DISCORD_TOKEN");
    let guild_id = env::var("GUILD_ID").expect("Thiếu biến môi trường GUILD_ID");
    let channel_id = env::var("VOICE_CHANNEL_ID").expect("Thiếu biến môi trường VOICE_CHANNEL_ID");

    vec![AccountConfig {
        index: 1,
        token: token.trim().to_string(),
        guild_id: guild_id.trim().to_string(),
        channel_id: channel_id.trim().to_string(),
        self_mute,
        self_deaf,
        self_video,
        watch_user_ids,
    }]
}

#[tokio::main]
async fn main() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let configs = load_configs();
    println!("Khởi động Discord AutoVoice (Rust) cho {} tài khoản...", configs.len());

    let mut handles = Vec::new();
    for cfg in configs {
        println!(
            "[Acc #{}] Tự xem stream của user_id: {}",
            cfg.index,
            cfg.watch_user_ids.join(", ")
        );
        handles.push(tokio::spawn(async move {
            let mut backoff_secs = 5u64;
            loop {
                println!("[Acc #{}] Đang kết nối tới Discord Gateway...", cfg.index);
                match run_gateway(&cfg, &mut backoff_secs).await {
                    Ok(()) => println!("[Acc #{}] Phiên kết nối đã đóng.", cfg.index),
                    Err(e) => eprintln!("[Acc #{}] Lỗi kết nối: {e}", cfg.index),
                }
                println!("[Acc #{}] Thử kết nối lại sau {} giây...", cfg.index, backoff_secs);
                tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                backoff_secs = (backoff_secs * 2).min(60);
            }
        }));
    }

    for h in handles {
        let _ = h.await;
    }
}

fn snapshot_streams(
    cfg: &AccountConfig,
    data: &Value,
    my_id: &str,
    streams: &mut HashMap<String, StreamState>,
    pending_stops: &mut VecDeque<String>,
) {
    for guild in data["guilds"].as_array().into_iter().flatten() {
        if guild["id"].as_str() != Some(cfg.guild_id.as_str()) {
            continue;
        }
        for state in guild["voice_states"].as_array().into_iter().flatten() {
            update_target_stream(cfg, state, my_id, streams, pending_stops);
        }
    }
}

fn update_target_stream(
    cfg: &AccountConfig,
    data: &Value,
    my_id: &str,
    streams: &mut HashMap<String, StreamState>,
    pending_stops: &mut VecDeque<String>,
) {
    let Some(user_id) = data["user_id"].as_str() else {
        return;
    };
    if user_id == my_id || !cfg.watch_user_ids.iter().any(|id| id == user_id) {
        return;
    }
    let streaming = data["channel_id"].as_str() == Some(cfg.channel_id.as_str())
        && data["self_stream"].as_bool().unwrap_or(false);
    let stream = streams.entry(user_id.to_string()).or_default();
    stream.target_streaming = streaming;
    if !streaming {
        if stream.is_watching {
            pending_stops.push_back(user_id.to_string());
        }
        stream.reset();
    }
}

fn reset_streams(
    streams: &mut HashMap<String, StreamState>,
    pending_stops: &mut VecDeque<String>,
    next_watch_at: &mut Option<Instant>,
) {
    streams.values_mut().for_each(StreamState::reset);
    pending_stops.clear();
    *next_watch_at = None;
}

async fn run_gateway(
    cfg: &AccountConfig,
    backoff_secs: &mut u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let url = "wss://gateway.discord.gg/?v=10&encoding=json";
    let (ws_stream, _) = connect_async(url).await?;
    let (write, mut read) = ws_stream.split();
    let write = Arc::new(Mutex::new(write));
    let seq = Arc::new(Mutex::new(None::<u64>));
    let mut hb_task: Option<tokio::task::JoinHandle<()>> = None;

    let mut my_user_id = String::new();
    let mut my_session_id = String::new();
    let mut in_channel = false;
    let mut has_server = false;
    let mut voice_ready_at: Option<Instant> = None;
    let mut rejoin_at: Option<Instant> = None;

    let mut streams: HashMap<String, StreamState> = HashMap::new();
    let mut pending_stops: VecDeque<String> = VecDeque::new();
    let mut next_watch_at: Option<Instant> = None;

    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut last_message = Instant::now();
    let mut silence_limit = Duration::from_secs(90);

    let res: Result<(), Box<dyn std::error::Error + Send + Sync>> = async {
        loop {
            let msg = tokio::select! {
                msg = read.next() => match msg {
                    Some(msg) => msg?,
                    None => break,
                },
                _ = tick.tick() => {
                    let now = Instant::now();
                    if last_message.elapsed() > silence_limit {
                        println!("[Acc #{}] Gateway không phản hồi, kết nối lại.", cfg.index);
                        break;
                    }
                    if rejoin_at.is_some_and(|at| now >= at) {
                        rejoin_at = None;
                        send_voice_state(&write, cfg).await?;
                        println!(
                            "[Acc #{}] Đã gửi lại yêu cầu vào kênh voice {} (Server: {})",
                            cfg.index, cfg.channel_id, cfg.guild_id
                        );
                    } else if let Some(user_id) = pending_stops.pop_front() {
                        println!("[Acc #{}] Ngừng xem, gửi STREAM_DELETE tới user_id: {user_id}", cfg.index);
                        write
                            .lock()
                            .await
                            .send(Message::Text(stream_payload(cfg, 19, &user_id)))
                            .await?;
                    } else if voice_ready_at.is_some_and(|at| now >= at)
                        && !next_watch_at.is_some_and(|at| now < at)
                    {
                        for user_id in &cfg.watch_user_ids {
                            let Some(stream) = streams.get_mut(user_id) else {
                                continue;
                            };
                            if !stream.target_streaming || stream.gave_up {
                                continue;
                            }
                            let label = if !stream.is_watching {
                                stream.is_watching = true;
                                stream.attempts = 1;
                                stream.retry_at = Some(now + RETRY_DELAY);
                                "Bắt đầu xem, gửi STREAM_WATCH tới"
                            } else if stream.confirmed || !stream.retry_at.is_some_and(|at| now >= at) {
                                continue;
                            } else if stream.attempts >= MAX_ATTEMPTS {
                                println!(
                                    "[Acc #{}] Gửi STREAM_WATCH {MAX_ATTEMPTS} lần không được xác nhận, dừng retry xem stream của user_id: {user_id}",
                                    cfg.index
                                );
                                stream.give_up();
                                continue;
                            } else {
                                stream.attempts += 1;
                                stream.retry_at = Some(now + RETRY_DELAY * stream.attempts);
                                "Chưa được xác nhận, gửi lại STREAM_WATCH tới"
                            };
                            next_watch_at = Some(now + WATCH_SPACING);
                            println!("[Acc #{}] {label} user_id: {user_id}", cfg.index);
                            write
                                .lock()
                                .await
                                .send(Message::Text(stream_payload(cfg, 20, user_id)))
                                .await?;
                            break;
                        }
                    }
                    continue;
                }
            };
            last_message = Instant::now();

            let text = match msg {
                Message::Text(t) => t,
                Message::Close(frame) => {
                    println!("[Acc #{}] Gateway đóng kết nối: {:?}", cfg.index, frame);
                    break;
                }
                _ => continue,
            };

            let payload: Value = serde_json::from_str(&text)?;
            if let Some(s) = payload["s"].as_u64() {
                *seq.lock().await = Some(s);
            }

            match payload["op"].as_u64() {
                // Opcode 10: Hello -> Bắt đầu Heartbeat và gửi Identify đầy đủ giống client web
                Some(10) => {
                    if let Some(handle) = hb_task.take() {
                        handle.abort();
                    }

                    let interval_ms = payload["d"]["heartbeat_interval"].as_u64().unwrap_or(41250);
                    silence_limit = Duration::from_millis(interval_ms * 2);
                    let write_hb = Arc::clone(&write);
                    let seq_hb = Arc::clone(&seq);

                    hb_task = Some(tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
                        loop {
                            ticker.tick().await;
                            let current_seq = *seq_hb.lock().await;
                            let hb = json!({ "op": 1, "d": current_seq }).to_string();
                            if write_hb.lock().await.send(Message::Text(hb)).await.is_err() {
                                break;
                            }
                        }
                    }));

                    let identify = json!({
                        "op": 2,
                        "d": {
                            "token": cfg.token,
                            "capabilities": 16381,
                            "properties": {
                                "os": "Windows",
                                "browser": "Chrome",
                                "device": ""
                            },
                            "presence": {
                                "status": "online",
                                "since": 0,
                                "activities": [],
                                "afk": false
                            },
                            "compress": false
                        }
                    })
                    .to_string();

                    write.lock().await.send(Message::Text(identify)).await?;
                }

                // Opcode 1: Server yêu cầu gửi Heartbeat ngay lập tức
                Some(1) => {
                    let current_seq = *seq.lock().await;
                    let hb = json!({ "op": 1, "d": current_seq }).to_string();
                    write.lock().await.send(Message::Text(hb)).await?;
                }

                // Opcode 0: Dispatch Event
                Some(0) => {
                    let now = Instant::now();
                    let event = payload["t"].as_str().unwrap_or("");
                    match event {
                        "READY" => {
                            *backoff_secs = 5;
                            let tag = payload["d"]["user"]["username"].as_str().unwrap_or("Unknown");
                            my_user_id = payload["d"]["user"]["id"].as_str().unwrap_or("").to_string();
                            my_session_id = payload["d"]["session_id"].as_str().unwrap_or("").to_string();
                            rejoin_at = None;
                            snapshot_streams(cfg, &payload["d"], &my_user_id, &mut streams, &mut pending_stops);
                            println!("[Acc #{}] Đã đăng nhập: {} (ID: {})", cfg.index, tag, my_user_id);

                            send_voice_state(&write, cfg).await?;
                            println!(
                                "[Acc #{}] Đã gửi yêu cầu vào kênh voice {} (Server: {})",
                                cfg.index, cfg.channel_id, cfg.guild_id
                            );
                        }
                        "READY_SUPPLEMENTAL" => {
                            snapshot_streams(cfg, &payload["d"], &my_user_id, &mut streams, &mut pending_stops);
                        }
                        "VOICE_STATE_UPDATE" => {
                            let data = &payload["d"];
                            if data["guild_id"].as_str() != Some(cfg.guild_id.as_str()) {
                                continue;
                            }
                            let event_uid = data["user_id"].as_str().unwrap_or("");
                            if event_uid != my_user_id {
                                update_target_stream(cfg, data, &my_user_id, &mut streams, &mut pending_stops);
                                continue;
                            }
                            let event_sid = data["session_id"].as_str().unwrap_or("");
                            if !my_session_id.is_empty() && !event_sid.is_empty() && event_sid != my_session_id {
                                continue;
                            }
                            let ch = data["channel_id"].as_str();
                            if ch == Some(cfg.channel_id.as_str()) {
                                rejoin_at = None;
                                in_channel = true;
                                if has_server {
                                    voice_ready_at.get_or_insert(now + SETTLE);
                                }
                            } else {
                                in_channel = false;
                                has_server = false;
                                voice_ready_at = None;
                                reset_streams(&mut streams, &mut pending_stops, &mut next_watch_at);
                                let reason = if ch.is_none() {
                                    "bị rời khỏi kênh voice"
                                } else {
                                    "bị chuyển sang kênh khác"
                                };
                                println!(
                                    "[Acc #{}] {} ({:?}), tự động vào lại sau {}s...",
                                    cfg.index,
                                    reason,
                                    ch,
                                    REJOIN_DELAY.as_secs()
                                );
                                rejoin_at = Some(now + REJOIN_DELAY);
                            }
                        }
                        "VOICE_SERVER_UPDATE" => {
                            let data = &payload["d"];
                            if data["guild_id"].as_str() != Some(cfg.guild_id.as_str()) {
                                continue;
                            }
                            has_server = data["endpoint"].as_str().is_some();
                            voice_ready_at = None;
                            reset_streams(&mut streams, &mut pending_stops, &mut next_watch_at);
                            if in_channel && has_server {
                                voice_ready_at.get_or_insert(now + SETTLE);
                            }
                        }
                        "STREAM_CREATE" | "STREAM_UPDATE" | "STREAM_DELETE" => {
                            let data = &payload["d"];
                            let key = data["stream_key"].as_str();
                            let Some(user_id) = cfg
                                .watch_user_ids
                                .iter()
                                .find(|id| key == Some(stream_key(cfg, id).as_str()))
                                .cloned()
                            else {
                                continue;
                            };
                            if !streams.get(&user_id).is_some_and(|s| s.is_watching) {
                                continue;
                            }
                            let Some(stream) = streams.get_mut(&user_id) else {
                                continue;
                            };
                            let listed = data["viewer_ids"]
                                .as_array()
                                .map(|ids| ids.iter().any(|id| id.as_str() == Some(my_user_id.as_str())));

                            if event == "STREAM_DELETE" {
                                let reason = data["reason"].as_str().unwrap_or("không rõ");
                                println!(
                                    "[Acc #{}] Discord đóng stream của user_id: {user_id}, lý do: {reason}",
                                    cfg.index
                                );
                                if reason == "unauthorized" {
                                    stream.unauthorized += 1;
                                    if stream.unauthorized >= MAX_UNAUTHORIZED {
                                        println!(
                                            "[Acc #{}] Dừng retry do unauthorized {MAX_UNAUTHORIZED} lần liên tiếp của user_id: {user_id}",
                                            cfg.index
                                        );
                                        stream.give_up();
                                        continue;
                                    }
                                }
                                stream.confirmed = false;
                                stream.retry_at = Some(now + RETRY_DELAY);
                            } else if event == "STREAM_CREATE" || listed == Some(true) {
                                if !stream.confirmed {
                                    println!("[Acc #{}] Đang xem stream của user_id: {user_id}", cfg.index);
                                }
                                stream.confirm();
                            } else if listed == Some(false) && stream.confirmed {
                                println!(
                                    "[Acc #{}] Không còn trong danh sách người xem của user_id: {user_id}, sẽ gửi lại",
                                    cfg.index
                                );
                                stream.confirmed = false;
                                stream.retry_at = Some(now + RETRY_DELAY);
                            }
                        }
                        _ => {}
                    }
                }

                // Opcode 7 (Reconnect) hoặc Opcode 9 (Invalid Session)
                Some(7) | Some(9) => {
                    println!("[Acc #{}] Nhận tín hiệu yêu cầu kết nối lại từ Discord.", cfg.index);
                    break;
                }
                _ => {}
            }
        }
        Ok(())
    }
    .await;

    if let Some(handle) = hb_task.take() {
        handle.abort();
    }

    res
}

async fn send_voice_state<S>(
    write: &Arc<Mutex<S>>,
    cfg: &AccountConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    S: SinkExt<Message> + Unpin,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    let voice_payload = json!({
        "op": 4,
        "d": {
            "guild_id": cfg.guild_id,
            "channel_id": cfg.channel_id,
            "self_mute": cfg.self_mute,
            "self_deaf": cfg.self_deaf,
            "self_video": cfg.self_video
        }
    })
    .to_string();

    write.lock().await.send(Message::Text(voice_payload)).await?;
    Ok(())
}
