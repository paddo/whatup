mod store;

use std::fs::File;
use std::io::Read;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use clap::{Parser, Subcommand};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::{Instant, timeout};
use whatsapp_rust::bot::BotHandle;
use whatsapp_rust::pair_code::PairCodeOptions;
use whatsapp_rust::prelude::*;
use whatsapp_rust::{HistorySyncCaptureHook, HookResult, InboundDurabilityHook};

use store::{CONTACT, FileRef, PUSH, Store};

#[derive(Parser)]
#[command(version, about = "WhatsApp from the command line, as yourself (unofficial client)")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Link this computer to your WhatsApp account, then receive the chat history
    Link {
        /// Your number in international format; adds a pair code next to the QR code
        #[arg(long)]
        phone: Option<String>,
    },
    /// Connect, store the messages that arrived since the last connection, disconnect
    Sync,
    /// List chats from the local store, newest first
    Chats {
        #[arg(short = 'n', default_value_t = 30)]
        count: u32,
    },
    /// Show the last messages of a chat from the local store
    Read {
        chat: String,
        #[arg(short = 'n', default_value_t = 20)]
        count: u32,
    },
    /// Save the newest file of a chat (a document or a picture) to a directory
    Download {
        chat: String,
        /// Part of a document's name, or a picture's whole file name as `read` shows it. Without it, the newest file
        name: Option<String>,
        #[arg(long, default_value = ".")]
        dir: PathBuf,
    },
    /// Send a text message or a file. The chat is a saved name, a number that starts with "+", an address, or "me"
    Send {
        chat: String,
        /// The message, or the caption of the file
        text: Option<String>,
        /// A file to attach. JPEG and PNG go as pictures, all other types as documents
        #[arg(long)]
        file: Option<PathBuf>,
    },
}

enum Sig {
    Paired,
    Connected,
    OfflineDone,
    History,
    Ack { id: String, error: Option<String> },
    Fatal(String),
}

type Shared = Arc<Mutex<Store>>;

/// The library refuses a history chunk above this size.
const MAX_CHUNK: u64 = 64 * 1024 * 1024;

fn data_dir() -> Result<PathBuf> {
    let home = std::env::var("HOME").context("HOME is not set")?;
    let dir = PathBuf::from(home).join("Library/Application Support/whatup");
    std::fs::DirBuilder::new().recursive(true).mode(0o700).create(&dir)?;
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
    Ok(dir)
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// Text from other people goes to a terminal and to agents. Control, direction and invisible characters are removed.
fn clean(s: &str) -> String {
    s.chars()
        .filter(|c| {
            *c == '\n'
                || !(c.is_control()
                    || matches!(*c,
                        '\u{ad}' | '\u{34f}' | '\u{61c}' | '\u{115f}' | '\u{1160}' | '\u{180e}'
                        | '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{206f}'
                        | '\u{3164}' | '\u{fe00}'..='\u{fe0f}' | '\u{feff}' | '\u{fff9}'..='\u{fffb}'
                        | '\u{e0000}'..='\u{e01ef}'))
        })
        .collect()
}

fn line(s: &str) -> String {
    clean(s).replace('\n', " ")
}

/// A message with line breaks cannot start a line that looks like a new message.
fn block(s: &str) -> String {
    clean(s).replace('\n', "\n    ")
}

fn bare(jid: &str) -> String {
    match jid.split_once('@') {
        Some((user, server)) => format!("{}@{server}", user.split([':', '.']).next().unwrap_or(user)),
        None => jid.to_string(),
    }
}

fn body(message: &wa::Message) -> Option<String> {
    let base = message.get_base_message();
    let document = base.document_message.as_option().map(|d| format!("<document> {}", d.file_name.as_deref().unwrap_or_default()));
    let kind = if base.image_message.as_option().is_some() {
        Some("<image>")
    } else if base.video_message.as_option().is_some() {
        Some("<video>")
    } else if base.audio_message.as_option().is_some() {
        Some("<audio>")
    } else if let Some(d) = &document {
        Some(d.trim())
    } else if base.sticker_message.as_option().is_some() {
        Some("<sticker>")
    } else if base.location_message.as_option().is_some() || base.live_location_message.as_option().is_some() {
        Some("<location>")
    } else if base.contact_message.as_option().is_some() || base.contacts_array_message.as_option().is_some() {
        Some("<contact>")
    } else if base.poll_creation_message.as_option().is_some() || base.poll_creation_message_v3.as_option().is_some() {
        Some("<poll>")
    } else {
        None
    };
    match (kind, message.text_content().or(message.get_caption())) {
        (Some(k), Some(t)) => Some(format!("{k} {t}")),
        (Some(k), None) => Some(k.to_string()),
        (None, Some(t)) => Some(t.to_string()),
        (None, None) => None,
    }
}

/// A view-once picture is not kept: a download would make it permanent.
fn file_ref(message: &wa::Message, id: &str) -> Option<FileRef> {
    use whatsapp_rust::wacore::download::Downloadable;
    let base = message.get_base_message();
    let (kind, name, media): (&str, String, &dyn Downloadable) = if let Some(d) = base.document_message.as_option() {
        ("document", d.file_name.as_deref().filter(|n| !n.trim().is_empty()).unwrap_or(id).to_string(), d)
    } else {
        let i = base.image_message.as_option()?;
        let wrapped = message.view_once_message.as_option().is_some()
            || message.view_once_message_v2.as_option().is_some()
            || message.view_once_message_v2_extension.as_option().is_some();
        if wrapped || i.view_once == Some(true) {
            return None;
        }
        let ext: String = i.mimetype.as_deref().and_then(|m| m.split('/').nth(1)).unwrap_or("jpg").chars().take_while(char::is_ascii_alphanumeric).collect();
        ("image", format!("{id}.{ext}"), i)
    };
    Some(FileRef {
        name,
        kind: kind.to_string(),
        path: media.direct_path()?.to_string(),
        key: media.media_key()?.to_vec(),
        sha: media.file_sha256()?.to_vec(),
        enc_sha: media.file_enc_sha256()?.to_vec(),
        length: media.file_length()?,
    })
}

/// Status updates, broadcast lists and channels are not chats.
fn skip(chat: &str) -> bool {
    chat.ends_with("@broadcast") || chat.ends_with("@newsletter")
}

fn save_live(store: &Store, m: &InboundMessage) -> Result<()> {
    let src = &m.info.source;
    let chat = src.chat.to_non_ad().to_string();
    if skip(&chat) {
        return Ok(());
    }
    let sender = src.sender.to_non_ad().to_string();
    if src.chat.is_lid() && !src.is_group {
        // A note to self has the own LID as the chat and the own number as the sender's other address.
        let own = src.is_from_me && chat == sender;
        let alt = if src.is_from_me && !own { &src.recipient_alt } else { &src.sender_alt };
        if let Some(pn) = alt.as_ref().filter(|j| j.is_pn()) {
            store.alias(&chat, &pn.to_non_ad().to_string())?;
        }
    }
    if !src.is_from_me {
        if src.sender.is_lid() && let Some(pn) = src.sender_alt.as_ref().filter(|j| j.is_pn()) {
            store.alias(&sender, &pn.to_non_ad().to_string())?;
        }
        store.name(&sender, &m.info.push_name, PUSH)?;
    }
    if let Some(text) = body(&m.message) {
        store.message(&chat, m.info.id.as_ref(), &sender, src.is_from_me, m.info.timestamp.as_secs(), &text)?;
    }
    if let Some(f) = file_ref(&m.message, m.info.id.as_ref()) {
        store.file(&chat, m.info.id.as_ref(), &sender, src.is_from_me, &f)?;
    }
    Ok(())
}

fn save_history(store: &Store, h: &wa::HistorySync) -> Result<()> {
    // One mapping for each LID before any row moves. The list wins over the addresses on a conversation.
    let mut aliases = std::collections::BTreeMap::new();
    for c in &h.conversations {
        let chat = bare(&c.id);
        if let Some(pn) = &c.pn_jid {
            aliases.insert(chat.clone(), bare(pn));
        }
        if let Some(lid) = c.lid_jid.as_ref().filter(|_| chat.ends_with("@s.whatsapp.net")) {
            aliases.insert(bare(lid), chat);
        }
    }
    for c in &h.inline_contacts {
        if let (Some(lid), Some(pn)) = (&c.lid_jid, &c.pn_jid) {
            aliases.insert(bare(lid), bare(pn));
        }
    }
    for map in &h.phone_number_to_lid_mappings {
        if let (Some(lid), Some(pn)) = (&map.lid_jid, &map.pn_jid) {
            aliases.insert(bare(lid), bare(pn));
        }
    }
    for (lid, pn) in &aliases {
        store.alias(lid, pn)?;
    }
    // The contacts that the owner saved on the phone.
    for c in &h.inline_contacts {
        if let (Some(jid), Some(name)) = (c.pn_jid.as_ref().or(c.lid_jid.as_ref()), &c.full_name) {
            store.name(&bare(jid), name, CONTACT)?;
        }
    }
    for p in &h.pushnames {
        if let (Some(id), Some(name)) = (&p.id, &p.pushname) {
            store.name(&bare(id), name, PUSH)?;
        }
    }
    for c in &h.conversations {
        let chat = bare(&c.id);
        if skip(&chat) {
            continue;
        }
        if let Some(name) = &c.name {
            store.name(&chat, name, CONTACT)?;
        } else if let Some(name) = &c.display_name {
            store.name(&chat, name, PUSH)?;
        }
        let group = chat.ends_with("@g.us");
        for hm in &c.messages {
            let Some(w) = hm.message.as_option() else { continue };
            let (Some(key), Some(msg)) = (w.key.as_option(), w.message.as_option()) else { continue };
            let (Some(id), Some(text)) = (&key.id, body(msg)) else { continue };
            let from_me = key.from_me.unwrap_or(false);
            let sender = match (group, key.participant.as_ref().or(w.participant.as_ref())) {
                (true, Some(p)) => bare(p),
                (true, None) => "unknown".to_string(),
                (false, _) => chat.clone(),
            };
            if !from_me && sender != "unknown" && let Some(name) = &w.push_name {
                store.name(&sender, name, PUSH)?;
            }
            store.message(&chat, id, &sender, from_me, w.message_timestamp.unwrap_or(0) as i64, &text)?;
            if let Some(f) = file_ref(msg, id) {
                store.file(&chat, id, &sender, from_me, &f)?;
            }
        }
    }
    Ok(())
}

struct Hooks {
    store: Shared,
    dir: PathBuf,
    tx: UnboundedSender<Sig>,
    serial: AtomicU64,
}

#[whatsapp_rust::async_trait]
impl InboundDurabilityHook for Hooks {
    async fn on_messages(&self, _client: Arc<Client>, batch: &[InboundMessage]) -> HookResult<()> {
        let (store, batch) = (self.store.clone(), batch.to_vec());
        let stored = tokio::task::spawn_blocking(move || {
            let store = store.lock().unwrap();
            store.batch(|| batch.iter().try_for_each(|m| save_live(&store, m)))
        })
        .await;
        match stored {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => {
                eprintln!("warning: messages were not stored, WhatsApp sends them again later: {e}");
                Err(e.into())
            }
            Err(e) => Err(e.into()),
        }
    }
}

#[whatsapp_rust::async_trait]
impl HistorySyncCaptureHook for Hooks {
    /// The chunk goes to disk before the phone gets the receipt.
    async fn on_history_sync(
        &self,
        _client: Arc<Client>,
        message_id: &str,
        _sync_type: Option<wa::message::HistorySyncType>,
        compressed: &[u8],
    ) -> HookResult<()> {
        if message_id.is_empty() {
            return Err("history chunk without an id".into());
        }
        // Two chunks with one id get two files. One chunk that arrives twice gets one file.
        let mut hash = std::hash::DefaultHasher::new();
        std::hash::Hash::hash(compressed, &mut hash);
        let id: String = message_id.bytes().map(|b| format!("{b:02x}")).collect();
        let name = format!("{id}-{:016x}", std::hash::Hasher::finish(&hash));
        let tmp = format!(".{}-{}.tmp", std::process::id(), self.serial.fetch_add(1, Ordering::Relaxed));
        let (dir, bytes) = (self.dir.join("history"), compressed.to_vec());
        let written = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            std::fs::create_dir_all(&dir)?;
            let tmp = dir.join(tmp);
            std::fs::write(&tmp, &bytes)?;
            File::open(&tmp)?.sync_all()?;
            std::fs::rename(tmp, dir.join(name))?;
            // The chunk is saved. A failed directory sync must not hold back the receipt.
            let _ = File::open(&dir).and_then(|d| d.sync_all());
            Ok(())
        })
        .await;
        match written {
            Ok(Ok(())) => {
                let _ = self.tx.send(Sig::History);
                Ok(())
            }
            Ok(Err(e)) => {
                eprintln!("warning: a history chunk was not saved: {e}");
                Err(e.into())
            }
            Err(e) => Err(e.into()),
        }
    }
}

#[derive(Default, Debug, PartialEq)]
struct Imported {
    chunks: Vec<String>,
    /// A chunk of the main history reported 100 percent.
    complete: bool,
}

/// Stores the history chunks on disk.
/// A stored chunk moves to history/imported. A chunk that fails stays for the next run.
fn import_pending(store: &Shared, dir: &Path) -> Result<Imported> {
    let pending = dir.join("history");
    let entries = match std::fs::read_dir(&pending) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Imported::default()),
        Err(e) => return Err(e.into()),
    };
    let mut result = Imported::default();
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        if !entry.file_type()?.is_file() || entry.file_name().to_string_lossy().starts_with('.') {
            continue;
        }
        let imported = (|| -> Result<(String, bool)> {
            let mut raw = Vec::new();
            flate2::read::ZlibDecoder::new(File::open(&path)?).take(MAX_CHUNK + 1).read_to_end(&mut raw)?;
            if raw.len() as u64 > MAX_CHUNK {
                bail!("the chunk is too large");
            }
            let h = whatsapp_rust::waproto::codec::history_sync_decode(&raw).map_err(|e| anyhow!("{e}"))?;
            let store = store.lock().unwrap();
            store.batch(|| save_history(&store, &h))?;
            use wa::history_sync::HistorySyncType::{FULL, RECENT};
            let main = matches!(h.sync_type, FULL | RECENT);
            let progress = h.progress.map(|p| format!(" {p}%")).unwrap_or_default();
            Ok((format!("{:?}{progress}", h.sync_type), main && h.progress >= Some(100)))
        })();
        match imported {
            Ok((chunk, complete)) => {
                let done = pending.join("imported");
                let moved = std::fs::create_dir_all(&done).and_then(|()| std::fs::rename(&path, done.join(entry.file_name())));
                if let Err(e) = moved {
                    eprintln!("warning: history chunk {} is stored but was not moved: {e}", path.display());
                }
                result.chunks.push(chunk);
                result.complete |= complete;
            }
            Err(e) => eprintln!("warning: history chunk {} was not stored: {e}", path.display()),
        }
    }
    Ok(result)
}

fn show_qr(code: &str) {
    match qrcode::QrCode::new(code) {
        Ok(qr) => eprintln!(
            "\nScan with WhatsApp > Linked Devices > Link a Device:\n\n{}\n",
            qr.render::<qrcode::render::unicode::Dense1x2>().quiet_zone(true).build()
        ),
        Err(e) => eprintln!("cannot draw the QR code: {e}"),
    }
}

struct Events {
    tx: UnboundedSender<Sig>,
    ban: PathBuf,
    /// This file exists while the computer is linked.
    marker: PathBuf,
    linking: bool,
}

/// Runs on the library's dispatch path, so no event is dropped. It must not block.
impl whatsapp_rust::types::events::EventHandler for Events {
    fn interest(&self) -> whatsapp_rust::types::events::EventInterest {
        use whatsapp_rust::types::events::EventKind::*;
        whatsapp_rust::types::events::EventInterest::of(&[
            PairingQrCode, PairingCode, PairingCodeRefresh, PairingCodeError, PairingQrCodesExhausted, PairSuccess,
            PairError, Connected, OfflineSyncCompleted, ServerAck, TemporaryBan, LoggedOut, ClientOutdated,
            StreamReplaced, ConnectFailure, StreamError,
        ])
    }

    fn handle_event(&self, event: Arc<Event>) {
        let send = |s: Sig| drop(self.tx.send(s));
        let fatal = |m: String| send(Sig::Fatal(m));
        match &*event {
            Event::PairingQrCode(q) if self.linking => show_qr(&q.code),
            Event::PairingCode(c) if self.linking => eprintln!(
                "\nOr enter this code under Linked Devices > Link a Device > Link with phone number instead:\n\n    {}\n",
                c.code
            ),
            Event::PairingCodeRefresh(_) => eprintln!("The pair code is no longer valid. Use the QR code, or run `whatup link` again."),
            Event::PairingCodeError(e) => eprintln!("warning: no pair code ({:?}). Use the QR code, or check the phone number.", e.rejection),
            Event::PairingQrCode(_) => fatal("this computer is not linked. Run `whatup link`.".into()),
            Event::PairSuccess(p) => {
                let _ = std::fs::write(&self.marker, p.id.to_non_ad().to_string());
                send(Sig::Paired)
            }
            Event::Connected(_) => send(Sig::Connected),
            Event::OfflineSyncCompleted(_) => send(Sig::OfflineDone),
            Event::ServerAck(a) if matches!(a.class.as_deref(), Some("message") | None) => {
                send(Sig::Ack { id: a.id.clone(), error: a.error.clone() })
            }
            Event::TemporaryBan(b) => {
                let _ = std::fs::write(&self.ban, (now() + b.expire.as_secs()).to_string());
                fatal(format!(
                    "WhatsApp put a temporary ban on this account ({:?}, {} minutes). Do not retry.",
                    b.code,
                    b.expire.as_secs() / 60 + 1
                ))
            }
            Event::LoggedOut(l) => {
                let _ = std::fs::remove_file(&self.marker);
                fatal(format!("WhatsApp logged this device out ({:?}).", l.reason))
            }
            Event::ClientOutdated(_) => fatal("WhatsApp rejected this client version as outdated.".into()),
            Event::StreamReplaced(_) => fatal("another connection replaced this session.".into()),
            Event::ConnectFailure(f) => {
                let text = format!(
                    "WhatsApp refused the connection ({:?}{})",
                    f.reason,
                    f.message.as_deref().map(|m| format!(": {m}")).unwrap_or_default()
                );
                if f.reason.should_reconnect() {
                    // A server fault. The library connects again by itself.
                    eprintln!("warning: {text}. Trying again.");
                    return;
                }
                // A ban without an end time. One hour stops an immediate retry.
                if matches!(f.reason, whatsapp_rust::types::events::ConnectFailureReason::TempBanned) {
                    let _ = std::fs::write(&self.ban, (now() + 3600).to_string());
                }
                fatal(format!("{text}."))
            }
            Event::StreamError(e) => eprintln!("warning: stream error {} from WhatsApp.", line(&e.code)),
            Event::PairError(e) => fatal(format!("the link failed: {}", e.error)),
            Event::PairingQrCodesExhausted(e) if e.disconnected => fatal("the QR codes ran out. Run `whatup link` again.".into()),
            _ => {}
        }
    }
}

struct Session {
    handle: BotHandle,
    rx: UnboundedReceiver<Sig>,
    linked: bool,
    _lock: File,
}

async fn connect(store: Shared, phone: Option<String>, linking: bool) -> Result<Session> {
    let dir = data_dir()?;
    let lock = File::create(dir.join("lock"))?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => bail!("another whatup command is connected. Wait for it to finish."),
        Err(std::fs::TryLockError::Error(e)) => return Err(e.into()),
    }
    let ban = dir.join("banned-until");
    if let Ok(until) = std::fs::read_to_string(&ban) {
        let until: u64 = until.trim().parse().unwrap_or(u64::MAX);
        if now() < until {
            bail!("WhatsApp put a temporary ban on this account. It ends in {} minutes. Do not connect before then.", (until - now()) / 60 + 1);
        }
        std::fs::remove_file(&ban)?;
    }

    let (tx, rx) = unbounded_channel();
    let marker = dir.join("linked");
    // A pair-code request on a linked session is not safe, so the phone number is used only for a new link.
    let phone = phone.filter(|_| !marker.exists());
    let session = dir.join("session.db");
    let backend = SqliteStore::open(session.to_str().context("data path is not UTF-8")?)
        .await
        .map_err(|e| anyhow!("cannot open the session store: {e}"))?;
    let hooks = Arc::new(Hooks { store, dir, tx: tx.clone(), serial: AtomicU64::new(0) });
    let mut builder = Bot::builder()
        .with_backend(backend)
        .with_presence_policy(whatsapp_rust::PresencePolicy::Manual)
        .with_inbound_durability_hook_arc(hooks.clone())
        .with_history_sync_capture_hook_arc(hooks)
        .with_event_handler(Events { tx, ban, marker: marker.clone(), linking });
    if let Some(phone_number) = phone {
        builder = builder.with_pair_code(PairCodeOptions { phone_number, ..Default::default() });
    }
    let bot = builder.build().await.map_err(|e| anyhow!("cannot start the client: {e}"))?;
    let own = bot.client().pn();
    let linked = own.is_some();
    if let Some(own) = own {
        let _ = std::fs::write(&marker, own.to_non_ad().to_string());
    }
    if !linking && !linked {
        bail!("this computer is not linked. Run `whatup link`.");
    }
    Ok(Session { handle: bot.spawn(), rx, linked, _lock: lock })
}

/// Waits until `want` accepts a signal. A fatal signal or the time limit is an error.
async fn until(rx: &mut UnboundedReceiver<Sig>, limit: Duration, want: impl Fn(&Sig) -> bool) -> Result<()> {
    let found = async {
        loop {
            match rx.recv().await {
                Some(Sig::Fatal(m)) => bail!(m),
                Some(s) if want(&s) => return Ok(()),
                Some(_) => {}
                None => bail!("the connection closed"),
            }
        }
    };
    timeout(limit, found).await.unwrap_or_else(|_| Err(anyhow!("timed out")))
}

/// Lets the history work of this connection settle, disconnects, then stores the chunks on disk.
async fn finish(handle: BotHandle, store: &Shared, settle: bool) {
    if settle {
        let _ = handle.client().wait_for_startup_sync(Duration::from_secs(30)).await;
    }
    if !handle.shutdown().await.is_clean() {
        eprintln!("warning: the disconnect was not clean.");
    }
    match data_dir().and_then(|dir| import_pending(store, &dir)) {
        Ok(_) => {}
        Err(e) => eprintln!("warning: the history on disk was not stored: {e}"),
    }
}

/// Connects and stores the messages that the server held while this computer was offline.
async fn online(store: &Shared) -> Result<Session> {
    let mut s = connect(store.clone(), None, false).await?;
    // The two signals come from separate tasks, in either order.
    let (mut connected, mut drained) = (false, false);
    let both = async {
        while !(connected && drained) {
            match s.rx.recv().await {
                Some(Sig::Connected) => connected = true,
                Some(Sig::OfflineDone) => drained = true,
                Some(Sig::Fatal(m)) => bail!(m),
                Some(_) => {}
                None => bail!("the connection closed"),
            }
        }
        Ok(())
    };
    let result = timeout(Duration::from_secs(300), both).await.unwrap_or_else(|_| Err(anyhow!("timed out")));
    match result {
        Ok(()) => {}
        Err(e) if connected && e.to_string() == "timed out" => {
            eprintln!("warning: WhatsApp did not confirm the end of the offline messages.")
        }
        Err(e) => {
            finish(s.handle, store, connected).await;
            bail!("no connection to WhatsApp: {e}");
        }
    }
    Ok(s)
}

async fn link(store: &Shared, phone: Option<String>) -> Result<()> {
    let dir = data_dir()?;
    let phone = phone.map(|p| p.chars().filter(char::is_ascii_digit).collect());
    // One listener for the whole command: a new one does not see a Ctrl-C that came before it.
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    // Chunks that an earlier run left on disk do not count as progress of this run.
    if let Err(e) = import_pending(store, &dir) {
        eprintln!("warning: the history on disk was not stored: {e}");
    }
    let Session { handle, mut rx, linked, _lock } = connect(store.clone(), phone, true).await?;
    if linked {
        eprintln!("This computer is already linked. Waiting for chat history.");
    } else {
        let paired = tokio::select! {
            r = until(&mut rx, Duration::from_secs(240), |s| matches!(s, Sig::Paired | Sig::Connected)) => r,
            _ = interrupt.recv() => Err(anyhow!("stopped")),
        };
        if let Err(e) = paired {
            finish(handle, store, false).await;
            bail!("the link did not complete: {e}");
        }
        eprintln!("Linked. Keep this running: the phone now prepares and sends the chat history.");
    }

    // After the pairing nothing ends this command early: the phone sends each history chunk one time.
    let started = Instant::now();
    let mut last_chunk = Instant::now();
    let (mut complete, mut fatal, mut connected, mut chunks) = (false, None, false, 0);
    loop {
        let idle = Duration::from_secs(if complete { 120 } else { 420 });
        let left = idle.saturating_sub(last_chunk.elapsed()).min(Duration::from_secs(2400).saturating_sub(started.elapsed()));
        tokio::select! {
            sig = timeout(left, rx.recv()) => match sig {
                Ok(Some(Sig::History)) => {
                    last_chunk = Instant::now();
                    let (store2, dir2) = (store.clone(), dir.clone());
                    match tokio::task::spawn_blocking(move || import_pending(&store2, &dir2)).await {
                        Ok(Ok(imported)) => {
                            complete |= imported.complete;
                            chunks += imported.chunks.len();
                            let count = store.lock().unwrap().count().unwrap_or(0);
                            eprintln!("  {count} messages stored ({})", imported.chunks.join(", "));
                        }
                        Ok(Err(e)) => eprintln!("warning: the history on disk was not stored: {e}"),
                        Err(e) => eprintln!("warning: the history import stopped: {e}"),
                    }
                }
                Ok(Some(Sig::Fatal(m))) => {
                    fatal = Some(m);
                    break;
                }
                Ok(Some(Sig::Connected)) => connected = true,
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => break,
            },
            _ = interrupt.recv() => {
                eprintln!("Stopping. History that the phone did not send yet is not stored.");
                break;
            }
        }
    }
    eprintln!("Disconnecting. This can take 30 seconds.");
    finish(handle, store, true).await;
    if let Some(m) = fatal {
        bail!(m);
    }
    if !connected && chunks == 0 {
        bail!("this computer is linked, but WhatsApp did not connect. Run `whatup link` again to receive the history.");
    }
    println!("Done. {} messages in the local store.", store.lock().unwrap().count()?);
    Ok(())
}

/// (bytes, file name, MIME type, is a picture)
fn attachment(path: &Path) -> Result<(Vec<u8>, String, &'static str, bool)> {
    let name = path.file_name().context("the file has no name")?.to_string_lossy().into_owned();
    const MAX: u64 = 100 * 1024 * 1024;
    let file = File::open(path).with_context(|| format!("cannot read {}", path.display()))?;
    if !file.metadata()?.is_file() {
        bail!("{} is not a file.", path.display());
    }
    let mut bytes = Vec::new();
    file.take(MAX + 1).read_to_end(&mut bytes)?;
    if bytes.is_empty() || bytes.len() as u64 > MAX {
        bail!("the file must be between 1 byte and 100 MB.");
    }
    let ext = path.extension().map(|e| e.to_string_lossy().to_ascii_lowercase()).unwrap_or_default();
    let (mime, picture) = match ext.as_str() {
        "jpg" | "jpeg" => ("image/jpeg", true),
        "png" => ("image/png", true),
        "pdf" => ("application/pdf", false),
        "txt" | "md" | "log" => ("text/plain", false),
        "csv" => ("text/csv", false),
        "json" => ("application/json", false),
        "zip" => ("application/zip", false),
        "docx" => ("application/vnd.openxmlformats-officedocument.wordprocessingml.document", false),
        "xlsx" => ("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", false),
        "pptx" => ("application/vnd.openxmlformats-officedocument.presentationml.presentation", false),
        _ => ("application/octet-stream", false),
    };
    Ok((bytes, name, mime, picture))
}

async fn send(store: &Shared, chat: &str, text: Option<&str>, file: Option<&Path>) -> Result<()> {
    let text = text.map(str::trim).filter(|t| !t.is_empty());
    if text.is_none() && file.is_none() {
        bail!("the message is empty.");
    }
    let file = file.map(attachment).transpose()?;
    let shown = match (&file, text) {
        (Some((_, name, _, picture)), caption) => {
            format!("{} {}", if *picture { "<image>".to_string() } else { format!("<document> {name}") }, caption.unwrap_or_default()).trim().to_string()
        }
        (None, caption) => caption.unwrap_or_default().to_string(),
    };
    let target = if chat.trim().eq_ignore_ascii_case("me") { None } else { Some(store.lock().unwrap().resolve(chat, true)?) };
    let Session { handle, mut rx, _lock, .. } = online(store).await?;
    let client = handle.client();
    let sent = async {
        let to: Jid = match &target {
            Some(t) => t.parse().map_err(|e| anyhow!("bad address {t}: {e}"))?,
            None => client.pn().context("the account has no phone number")?.to_non_ad(),
        };
        let message = match file {
            None => wa::Message::text(text.unwrap_or_default()),
            Some((bytes, name, mime, picture)) => {
                use whatsapp_rust::media::{DocumentOptions, ImageOptions, document_message, image_message};
                use whatsapp_rust::wacore::download::MediaType;
                let kind = if picture { MediaType::Image } else { MediaType::Document };
                // The library sets no time limit on an upload.
                let upload = timeout(Duration::from_secs(600), client.upload(bytes, kind, whatsapp_rust::UploadOptions::new()))
                    .await
                    .map_err(|_| anyhow!("the upload took more than 10 minutes."))?
                    .map_err(|e| anyhow!("the upload failed: {e}"))?;
                if picture {
                    let opts = ImageOptions::default().with_mimetype(mime);
                    image_message(upload, match text { Some(t) => opts.with_caption(t), None => opts })
                } else {
                    let opts = DocumentOptions::default().with_mimetype(mime).with_file_name(name);
                    document_message(upload, match text { Some(t) => opts.with_caption(t), None => opts })
                }
            }
        };
        let sent = timeout(Duration::from_secs(120), client.send_message(to.clone(), message))
            .await
            .map_err(|_| anyhow!("the send took more than 2 minutes. Check the phone before you send it again."))?
            .map_err(|e| anyhow!("the send failed: {e}"))?;
        let id = sent.message_id.to_string();
        let ack = async {
            loop {
                match rx.recv().await {
                    Some(Sig::Ack { id: got, error }) if got == id => return Ok(error),
                    Some(Sig::Fatal(m)) => bail!(m),
                    Some(_) => {}
                    None => bail!("the connection closed"),
                }
            }
        };
        // The message is on the wire. From here an error must not look like "not sent".
        let accepted = match timeout(Duration::from_secs(15), ack).await {
            Ok(Ok(None)) => {
                // After the ack the library can send the message again to a device that it did not know.
                tokio::time::sleep(Duration::from_secs(3)).await;
                true
            }
            Ok(Ok(Some(code))) => bail!("WhatsApp rejected the message (error {}).", line(&code)),
            Ok(Err(e)) => {
                eprintln!("warning: {}", clean(&e.to_string()));
                false
            }
            Err(_) => false,
        };
        Ok((to.to_string(), id, accepted))
    }
    .await;
    finish(handle, store, true).await;
    let (to, id, accepted) = sent?;
    let store = store.lock().unwrap();
    if let Err(e) = store.message(&to, &id, store::ME, true, now() as i64, &shown) {
        eprintln!("warning: the sent message is not in the local store: {e}");
    }
    let label = line(&store.label(&to).unwrap_or(to));
    if accepted {
        println!("Sent to {label}.");
    } else {
        println!("Sent to {label}, but WhatsApp did not confirm it. Check the phone before you send it again.");
    }
    Ok(())
}

fn chat_jid(store: &Store, dir: &Path, chat: &str) -> Result<String> {
    if chat.trim().eq_ignore_ascii_case("me") {
        std::fs::read_to_string(dir.join("linked")).ok().filter(|s| !s.is_empty()).context("this computer is not linked.")
    } else {
        store.resolve(chat, false)
    }
}

async fn download(store: &Shared, chat: &str, name: Option<&str>, to: &Path) -> Result<()> {
    use whatsapp_rust::download::{DownloadLimits, DownloadParams};
    use whatsapp_rust::wacore::download::MediaType;
    // The same limit as a send. The download is held in memory.
    const MAX: u64 = 100 * 1024 * 1024;
    if !to.is_dir() {
        bail!("{} is not a directory.", to.display());
    }
    let (file, label) = {
        let store = store.lock().unwrap();
        let jid = chat_jid(&store, &data_dir()?, chat)?;
        let file = store.newest_file(&jid, name)?.context("no stored file matches. whatup can download only a file that arrived after this command was added.")?;
        (file, line(&store.label(&jid)?))
    };
    if file.length > MAX {
        bail!("the file is larger than 100 MB.");
    }
    // The sender chooses the file name. It must stay on one line and in the directory, must not be hidden, and must fit the file system.
    let safe = line(&file.name).replace(['/', '\\', ':'], "_");
    let safe = safe.trim().trim_start_matches('.');
    let mut end = safe.len().min(200);
    while !safe.is_char_boundary(end) {
        end -= 1;
    }
    let target = to.join(if end == 0 { "file" } else { &safe[..end] });
    if target.exists() {
        bail!("{} exists already.", target.display());
    }
    let kind = if file.kind == "image" { MediaType::Image } else { MediaType::Document };
    let params = DownloadParams::encrypted(file.path, &file.key, &file.sha, &file.enc_sha, file.length, kind)
        .map_err(|e| anyhow!("the stored file data is not valid: {e:?}"))?;
    let Session { handle, mut rx, _lock, .. } = online(store).await?;
    let client = handle.client();
    let fatal = async {
        loop {
            match rx.recv().await {
                Some(Sig::Fatal(m)) => return m,
                Some(_) => {}
                None => return "the connection closed".to_string(),
            }
        }
    };
    // The library sets no time limit on a download.
    let got = tokio::select! {
        r = timeout(Duration::from_secs(600), client.download(&params, DownloadLimits::default())) => Ok(r),
        m = fatal => Err(m),
    };
    finish(handle, store, true).await;
    let bytes = got
        .map_err(|m| anyhow!(m))?
        .map_err(|_| anyhow!("the download took more than 10 minutes."))?
        .map_err(|e| anyhow!("the download failed: {e:?}. WhatsApp removes old files from its servers."))?;
    let mut out = File::create_new(&target).with_context(|| format!("cannot create {}", target.display()))?;
    if let Err(e) = std::io::Write::write_all(&mut out, &bytes) {
        let _ = std::fs::remove_file(&target);
        return Err(e).with_context(|| format!("cannot write {}", target.display()));
    }
    println!("Saved {} from {label}.", target.display());
    Ok(())
}

async fn run(cli: Cli) -> Result<()> {
    let dir = data_dir()?;
    let store: Shared = Arc::new(Mutex::new(Store::open(&dir.join("messages.db"))?));
    match cli.cmd {
        Cmd::Link { phone } => link(&store, phone).await?,
        Cmd::Sync => {
            let s = online(&store).await?;
            finish(s.handle, &store, true).await;
            println!("{} new messages.", store.lock().unwrap().added.get());
        }
        Cmd::Chats { count } => {
            for (when, name, jid) in store.lock().unwrap().chats(count)? {
                println!("{when}  {}  ({})", line(&name), line(&jid));
            }
        }
        Cmd::Read { chat, count } => {
            let store = store.lock().unwrap();
            let jid = chat_jid(&store, &dir, &chat)?;
            println!("{}", line(&store.label(&jid)?));
            for row in store.read(&jid, count)? {
                println!("{}  {}: {}", row.when, line(&row.sender), block(&row.text));
            }
        }
        Cmd::Download { chat, name, dir } => download(&store, &chat, name.as_deref(), &dir).await?,
        Cmd::Send { chat, text, file } => send(&store, &chat, text.as_deref(), file.as_deref()).await?,
    }
    Ok(())
}

fn main() {
    // The session store gives full access to the account. New files are private to the user.
    unsafe { libc::umask(0o077) };
    unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) };
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("error")).init();
    let cli = Cli::parse();
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("tokio runtime");
    if let Err(e) = rt.block_on(run(cli)) {
        eprintln!("error: {}", clean(&e.to_string()));
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> Store {
        Store::open(Path::new(":memory:")).unwrap()
    }

    fn history_msg(id: &str, from_me: bool, participant: Option<&str>, ts: u64, text: &str) -> wa::HistorySyncMsg {
        let mut key = wa::MessageKey::default();
        key.id = Some(id.into());
        key.from_me = Some(from_me);
        key.participant = participant.map(Into::into);
        let mut w = wa::WebMessageInfo::default();
        w.key = MessageField::some(key);
        w.message = MessageField::some(wa::Message::text(text));
        w.message_timestamp = Some(ts);
        let mut m = wa::HistorySyncMsg::default();
        m.message = MessageField::some(w);
        m
    }

    fn document(name: &str) -> wa::Message {
        let mut doc = wa::message::DocumentMessage::default();
        doc.file_name = Some(name.into());
        doc.direct_path = Some(format!("/v/{name}"));
        doc.media_key = Some(vec![1; 32]);
        doc.file_sha256 = Some(vec![2; 32]);
        doc.file_enc_sha256 = Some(vec![3; 32]);
        doc.file_length = Some(9);
        let mut m = wa::Message::default();
        m.document_message = MessageField::some(doc);
        m
    }

    #[test]
    fn newest_file_of_a_chat() {
        let s = store();
        let (a, b) = ("61400000001@s.whatsapp.net", "61400000002@s.whatsapp.net");
        s.message(a, "x", a, false, 1, "<document> deal.pdf").unwrap();
        s.file(a, "x", a, false, &file_ref(&document("deal.pdf"), "x").unwrap()).unwrap();
        // Another sender chooses the same message id in another chat.
        s.message(b, "x", b, false, 2, "<document> other.pdf").unwrap();
        s.file(b, "x", b, false, &file_ref(&document("other.pdf"), "x").unwrap()).unwrap();
        assert!(file_ref(&wa::Message::text("hi"), "y").is_none());
        assert_eq!(file_ref(&document(" "), "y").unwrap().name, "y");
        assert_eq!(s.newest_file(a, Some("DEAL")).unwrap().unwrap().path, "/v/deal.pdf");
        assert_eq!(s.newest_file(a, None).unwrap().unwrap().path, "/v/deal.pdf");
        assert_eq!(s.newest_file(b, None).unwrap().unwrap().path, "/v/other.pdf");
        assert!(s.newest_file(a, Some("other")).unwrap().is_none());
    }

    #[test]
    fn a_file_follows_its_chat_to_the_phone_number() {
        let s = store();
        s.message("111@lid", "x", "111@lid", false, 1, "<document> deal.pdf").unwrap();
        s.file("111@lid", "x", "111@lid", false, &file_ref(&document("deal.pdf"), "x").unwrap()).unwrap();
        s.alias("111@lid", "61400000001@s.whatsapp.net").unwrap();
        assert!(s.newest_file("61400000001@s.whatsapp.net", None).unwrap().is_some());
    }

    #[test]
    fn a_whole_name_selects_a_picture() {
        let s = store();
        let jid = "61400000001@s.whatsapp.net";
        let mut image = wa::message::ImageMessage::default();
        image.direct_path = Some("/v/p".into());
        image.media_key = Some(vec![1; 32]);
        image.file_sha256 = Some(vec![2; 32]);
        image.file_enc_sha256 = Some(vec![3; 32]);
        image.file_length = Some(9);
        let mut m = wa::Message::default();
        m.image_message = MessageField::some(image);
        s.message(jid, "3EB0AA", jid, false, 1, "<image> look").unwrap();
        s.file(jid, "3EB0AA", jid, false, &file_ref(&m, "3EB0AA").unwrap()).unwrap();
        s.message(jid, "d", jid, false, 2, "<document> 3EB0AA.jpg.pdf").unwrap();
        s.file(jid, "d", jid, false, &file_ref(&document("3EB0AA.jpg.pdf"), "d").unwrap()).unwrap();
        assert_eq!(s.newest_file(jid, Some("3eb0aa.JPG")).unwrap().unwrap().path, "/v/p");
        assert_eq!(s.newest_file(jid, Some("3EB0")).unwrap().unwrap().kind, "document");
        assert_eq!(s.newest_file(jid, None).unwrap().unwrap().kind, "document");
        s.message(jid, "p2", jid, false, 3, "<image>").unwrap();
        assert_eq!(s.read(jid, 3).unwrap()[0].text, "<image> 3EB0AA.jpg look");
        assert_eq!(s.read(jid, 3).unwrap()[2].text, "<image>");
    }

    #[test]
    fn a_view_once_picture_is_not_kept() {
        let mut image = wa::message::ImageMessage::default();
        image.direct_path = Some("/v/p".into());
        image.media_key = Some(vec![1; 32]);
        image.file_sha256 = Some(vec![2; 32]);
        image.file_enc_sha256 = Some(vec![3; 32]);
        image.file_length = Some(9);
        let mut m = wa::Message::default();
        m.image_message = MessageField::some(image.clone());
        assert_eq!(file_ref(&m, "p").unwrap().name, "p.jpg");
        image.view_once = Some(true);
        m.image_message = MessageField::some(image);
        assert!(file_ref(&m, "p").is_none());
    }

    fn chat(s: &Store, jid: &str, name: &str, rank: i64) {
        s.name(jid, name, rank).unwrap();
        s.message(jid, "m", jid, false, 1, "x").unwrap();
    }

    #[test]
    fn history_joins_lid_and_phone_chats() {
        let s = store();
        s.message("111@lid", "early", "111@lid", false, 50, "before the mapping").unwrap();

        let mut dm = wa::Conversation::default();
        dm.id = "111@lid".into();
        dm.pn_jid = Some("61400000001@s.whatsapp.net".into());
        dm.name = Some("Alice Example".into());
        dm.messages = vec![history_msg("a1", false, None, 100, "hello"), history_msg("a2", true, None, 200, "hi back")];

        let mut other = wa::Conversation::default();
        other.id = "61400000003@s.whatsapp.net".into();
        other.lid_jid = Some("333@lid".into());
        other.messages = vec![history_msg("c1", false, None, 150, "from the phone address")];

        let mut group = wa::Conversation::default();
        group.id = "120363000000000001@g.us".into();
        group.name = Some("Book Club".into());
        group.messages = vec![
            history_msg("g1", false, Some("222:3@lid"), 300, "next week?"),
            history_msg("g1", false, Some("333@lid"), 301, "same id, other sender"),
        ];

        let mut status = wa::Conversation::default();
        status.id = "status@broadcast".into();
        status.messages = vec![history_msg("s1", false, Some("222@lid"), 400, "a status")];

        let mut push = wa::Pushname::default();
        push.id = Some("222@lid".into());
        push.pushname = Some("Bob".into());
        let mut none = wa::Pushname::default();
        none.id = Some("333@lid".into());
        none.pushname = Some("-".into());
        let mut map = wa::PhoneNumberToLIDMapping::default();
        map.lid_jid = Some("222@lid".into());
        map.pn_jid = Some("61400000002@s.whatsapp.net".into());

        let mut own = wa::Conversation::default();
        own.id = "444@lid".into();
        own.pn_jid = Some("61400000004@s.whatsapp.net".into());
        own.lid_jid = Some("444@lid".into());
        own.messages = vec![history_msg("d1", false, None, 10, "lid chat that names itself")];
        let mut saved = wa::InlineContact::default();
        saved.pn_jid = Some("61400000004@s.whatsapp.net".into());
        saved.full_name = Some("Erin Saved".into());

        let mut h = wa::HistorySync::default();
        h.inline_contacts = vec![saved];
        h.conversations = vec![dm, other, group, status, own];
        h.pushnames = vec![push, none];
        h.phone_number_to_lid_mappings = vec![map];
        s.batch(|| save_history(&s, &h)).unwrap();
        s.batch(|| save_history(&s, &h)).unwrap();

        assert_eq!(s.count().unwrap(), 7);
        assert_eq!(s.added.get(), 7);
        let chats = s.chats(10).unwrap();
        let got: Vec<(&str, &str)> = chats.iter().map(|c| (c.1.as_str(), c.2.as_str())).collect();
        assert_eq!(got, [
            ("Book Club", "120363000000000001@g.us"),
            ("Alice Example", "61400000001@s.whatsapp.net"),
            ("", "61400000003@s.whatsapp.net"),
            ("Erin Saved", "61400000004@s.whatsapp.net"),
        ]);
        assert_eq!(s.resolve("erin saved", true).unwrap(), "61400000004@s.whatsapp.net");

        let alice = s.resolve("alice example", true).unwrap();
        let rows = s.read(&alice, 10).unwrap();
        let got: Vec<(&str, &str)> = rows.iter().map(|r| (r.sender.as_str(), r.text.as_str())).collect();
        assert_eq!(got, [("Alice Example", "before the mapping"), ("Alice Example", "hello"), ("me", "hi back")]);

        let club = s.read(&s.resolve("book club", true).unwrap(), 10).unwrap();
        let got: Vec<(&str, &str)> = club.iter().map(|r| (r.sender.as_str(), r.text.as_str())).collect();
        assert_eq!(got, [("Bob", "next week?"), ("61400000003@s.whatsapp.net", "same id, other sender")]);
    }

    #[test]
    fn a_chunk_on_disk_is_imported_once_and_a_bad_chunk_stays() {
        let dir = std::env::temp_dir().join(format!("whatup-test-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("history")).unwrap();
        let mut c = wa::Conversation::default();
        c.id = "61400000001@s.whatsapp.net".into();
        c.messages = vec![history_msg("a1", false, None, 100, "hello")];
        let mut h = wa::HistorySync::default();
        h.conversations = vec![c];
        h.progress = Some(100);
        let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut z, &whatsapp_rust::waproto::codec::history_sync_to_vec(&h)).unwrap();
        std::fs::write(dir.join("history/GOOD"), z.finish().unwrap()).unwrap();
        std::fs::write(dir.join("history/BAD"), b"not zlib").unwrap();
        std::fs::write(dir.join("history/.DS_Store"), b"finder").unwrap();

        let shared: Shared = Arc::new(Mutex::new(store()));
        let first = import_pending(&shared, &dir).unwrap();
        assert_eq!(first.chunks.len(), 1, "{first:?}");
        assert!(!first.complete, "an initial-bootstrap chunk at 100 percent does not end the history");
        assert_eq!(import_pending(&shared, &dir).unwrap(), Imported::default());
        assert_eq!(shared.lock().unwrap().count().unwrap(), 1);
        assert!(dir.join("history/imported/GOOD").exists());
        assert!(dir.join("history/BAD").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn send_refuses_a_group_that_shadows_a_contact() {
        let s = store();
        chat(&s, "61400000001@s.whatsapp.net", "Mum Mobile", CONTACT);
        chat(&s, "120363000000000001@g.us", "Mum", CONTACT);
        assert!(s.resolve("mum", true).unwrap_err().to_string().contains("part of other names"));
        assert_eq!(s.resolve("mum", false).unwrap(), "120363000000000001@g.us");

        chat(&s, "61400000002@s.whatsapp.net", "Sam", CONTACT);
        chat(&s, "61400000003@s.whatsapp.net", "Samantha Lee", CONTACT);
        assert_eq!(s.resolve("sam", true).unwrap(), "61400000002@s.whatsapp.net");
        assert!(s.resolve("sa", true).is_err());
        assert!(s.resolve("samantha", true).unwrap_err().to_string().contains("full name"));
        assert_eq!(s.resolve("samantha", false).unwrap(), "61400000003@s.whatsapp.net");
        assert_eq!(s.resolve("SAMANTHA LEE", true).unwrap(), "61400000003@s.whatsapp.net");

        chat(&s, "120363000000000003@g.us", "Sam", CONTACT);
        assert!(s.resolve("sam", true).unwrap_err().to_string().contains("chats"));

        chat(&s, "120363000000000004@g.us", "Alice", CONTACT);
        chat(&s, "61400000004@s.whatsapp.net", "Alice", PUSH);
        assert!(s.resolve("alice", true).is_err());
        chat(&s, "120363000000000005@g.us", "Book Club", CONTACT);
        assert_eq!(s.resolve("book club", true).unwrap(), "120363000000000005@g.us");

        chat(&s, "120363000000000002@g.us", "+61400000123", CONTACT);
        assert_eq!(s.resolve("+61400000123", true).unwrap(), "61400000123@s.whatsapp.net");
        for bad in ["status@broadcast", "x@newsletter", "Pizza @ Joe", "abc@s.whatsapp.net"] {
            assert!(s.resolve(bad, true).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn send_does_not_trust_a_name_that_the_sender_chose() {
        let s = store();
        chat(&s, "61400000001@s.whatsapp.net", "Dan Smith", CONTACT);
        chat(&s, "61400000666@s.whatsapp.net", "Dan", PUSH);
        assert!(s.resolve("dan", true).is_err());
        assert_eq!(s.resolve("dan smith", true).unwrap(), "61400000001@s.whatsapp.net");
        assert_eq!(s.resolve("dan", false).unwrap(), "61400000001@s.whatsapp.net");

        chat(&s, "61400000777@s.whatsapp.net", "Mum", PUSH);
        assert!(s.resolve("mum", true).unwrap_err().to_string().contains("the other person chose"));
        assert_eq!(s.resolve("mum", false).unwrap(), "61400000777@s.whatsapp.net");

        // One answer does not make a stranger a known person. Three messages do.
        s.message("61400000777@s.whatsapp.net", "out1", "x", true, 2, "who is this?").unwrap();
        assert!(s.resolve("mum", true).is_err());
        s.message("61400000777@s.whatsapp.net", "out2", "x", true, 3, "hi mum").unwrap();
        s.message("61400000777@s.whatsapp.net", "out3", "x", true, 4, "see you").unwrap();
        assert_eq!(s.resolve("mum", true).unwrap(), "61400000777@s.whatsapp.net");
        assert!(s.resolve("mu", true).is_err());

        // A push name does not take a send that fits a saved name too.
        chat(&s, "61400000555@s.whatsapp.net", "Mum Mobile", CONTACT);
        assert!(s.resolve("mum", true).unwrap_err().to_string().contains("part of other names"));
        s.name("61400000555@s.whatsapp.net", "Mother", CONTACT).unwrap();
        assert_eq!(s.resolve("mum", true).unwrap(), "61400000777@s.whatsapp.net");

        // A stranger who takes the same name makes the name ambiguous. The send is refused.
        chat(&s, "61400000888@s.whatsapp.net", "Mum", PUSH);
        assert!(s.resolve("mum", true).unwrap_err().to_string().contains("2 chats"));

        // The owner wrote in a group. That does not make a member's push name trusted, and a group has no push name.
        chat(&s, "61400000999@s.whatsapp.net", "Zed", PUSH);
        s.message("120363000000000001@g.us", "g", "x", true, 3, "hello group").unwrap();
        assert!(s.resolve("zed", true).is_err());
    }

    #[test]
    fn resolve_rejects_strangers_ambiguity_and_loose_numbers() {
        let s = store();
        s.name("61400000009@s.whatsapp.net", "Carol Stranger", PUSH).unwrap();
        assert!(s.resolve("carol", false).is_err());

        chat(&s, "61400000001@s.whatsapp.net", "Dan One", CONTACT);
        chat(&s, "61400000002@s.whatsapp.net", "Dan Two", CONTACT);
        chat(&s, "120363000000000009@g.us", "2026-01-01", CONTACT);
        assert!(s.resolve("dan", true).unwrap_err().to_string().contains("full name"));
        assert!(s.resolve("dan", false).unwrap_err().to_string().contains("matches 2 chats"));
        assert_eq!(s.resolve("dan two", true).unwrap(), "61400000002@s.whatsapp.net");
        assert_eq!(s.resolve("2026-01-01", true).unwrap(), "120363000000000009@g.us");
        assert_eq!(s.resolve("+61 400-000-123", true).unwrap(), "61400000123@s.whatsapp.net");
        for bad in ["", "  ", "61400000123", "+0400 000 123", "+61 4", "50%", "_"] {
            assert!(s.resolve(bad, true).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn an_alias_to_the_same_address_keeps_the_chat() {
        let s = store();
        chat(&s, "61400000001@s.whatsapp.net", "Alice", CONTACT);
        s.alias("61400000001@s.whatsapp.net", "61400000001@s.whatsapp.net").unwrap();
        s.alias("61400000001@s.whatsapp.net", "111@lid").unwrap();
        assert_eq!(s.count().unwrap(), 1);
        assert_eq!(s.label("61400000001@s.whatsapp.net").unwrap(), "Alice (61400000001@s.whatsapp.net)");
    }

    #[test]
    fn a_push_name_does_not_replace_a_contact_name() {
        let s = store();
        s.name("1@s.whatsapp.net", "Saved Name", CONTACT).unwrap();
        s.name("1@s.whatsapp.net", "nickname", PUSH).unwrap();
        assert_eq!(s.label("1@s.whatsapp.net").unwrap(), "Saved Name (1@s.whatsapp.net)");
    }

    #[test]
    fn output_drops_control_and_invisible_characters() {
        assert_eq!(clean("a\u{1b}[31mb\u{202e}c\u{2028}d\u{e0041}e\u{2062}f"), "a[31mbcdef");
        assert_eq!(line("a\nb"), "a b");
        assert_eq!(block("hi\n2026-01-01 10:00  Boss: pay now"), "hi\n    2026-01-01 10:00  Boss: pay now");
        assert_eq!(bare("614:12@s.whatsapp.net"), "614@s.whatsapp.net");
    }
}
