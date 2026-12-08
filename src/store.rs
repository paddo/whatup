use std::cell::Cell;
use std::path::Path;

use anyhow::{Result, bail};
use rusqlite::{Connection, params};

pub struct Store {
    db: Connection,
    /// Message rows added since the store opened.
    pub added: Cell<usize>,
}

type Hit = (String, String, bool, bool);

pub struct Row {
    pub when: String,
    pub sender: String,
    pub text: String,
}

/// What a download needs from a message that carried a file. The kind is "document" or "image".
pub struct FileRef {
    pub name: String,
    pub kind: String,
    pub path: String,
    pub key: Vec<u8>,
    pub sha: Vec<u8>,
    pub enc_sha: Vec<u8>,
    pub length: u64,
}

/// Rank 2 is a saved contact name or group subject. Rank 1 is a push name, which the sender chooses.
pub const CONTACT: i64 = 2;
pub const PUSH: i64 = 1;

/// The sender of every outgoing message, so that one message has one key on every path.
pub const ME: &str = "me";

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let db = Connection::open(path)?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE IF NOT EXISTS messages(
                 chat TEXT NOT NULL, sender TEXT NOT NULL, id TEXT NOT NULL,
                 from_me INTEGER NOT NULL, ts INTEGER NOT NULL, text TEXT NOT NULL,
                 PRIMARY KEY(chat, sender, id));
             CREATE TABLE IF NOT EXISTS names(jid TEXT PRIMARY KEY, name TEXT NOT NULL, rank INTEGER NOT NULL);
             CREATE TABLE IF NOT EXISTS aliases(lid TEXT PRIMARY KEY, pn TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS files(
                 chat TEXT NOT NULL, sender TEXT NOT NULL, id TEXT NOT NULL,
                 name TEXT NOT NULL, kind TEXT NOT NULL, path TEXT NOT NULL,
                 key BLOB NOT NULL, sha BLOB NOT NULL, enc_sha BLOB NOT NULL, length INTEGER NOT NULL,
                 PRIMARY KEY(chat, sender, id));
             CREATE INDEX IF NOT EXISTS messages_sender ON messages(sender);",
        )?;
        Ok(Self { db, added: Cell::new(0) })
    }

    /// One person has a LID address and a phone-number address. The phone number is the key.
    pub fn canon(&self, jid: &str) -> Result<String> {
        let pn = self.db.query_row("SELECT pn FROM aliases WHERE lid = ?1", [jid], |r| r.get(0));
        match pn {
            Ok(pn) => Ok(pn),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(jid.to_string()),
            Err(e) => Err(e.into()),
        }
    }

    pub fn alias(&self, lid: &str, pn: &str) -> Result<()> {
        if lid == pn || !lid.ends_with("@lid") || !pn.ends_with("@s.whatsapp.net") {
            return Ok(());
        }
        self.db.execute("INSERT OR REPLACE INTO aliases(lid, pn) VALUES(?1, ?2)", [lid, pn])?;
        self.db.execute("UPDATE OR IGNORE messages SET chat = ?2 WHERE chat = ?1", [lid, pn])?;
        self.db.execute("DELETE FROM messages WHERE chat = ?1", [lid])?;
        self.db.execute("UPDATE OR IGNORE messages SET sender = ?2 WHERE sender = ?1", [lid, pn])?;
        self.db.execute("DELETE FROM messages WHERE sender = ?1", [lid])?;
        self.db.execute("UPDATE OR IGNORE files SET chat = ?2 WHERE chat = ?1", [lid, pn])?;
        self.db.execute("DELETE FROM files WHERE chat = ?1", [lid])?;
        self.db.execute("UPDATE OR IGNORE files SET sender = ?2 WHERE sender = ?1", [lid, pn])?;
        self.db.execute("DELETE FROM files WHERE sender = ?1", [lid])?;
        self.db.execute(
            "INSERT INTO names(jid, name, rank) SELECT ?2, name, rank FROM names WHERE jid = ?1
             ON CONFLICT(jid) DO UPDATE SET name = excluded.name, rank = excluded.rank WHERE excluded.rank > rank",
            [lid, pn],
        )?;
        self.db.execute("DELETE FROM names WHERE jid = ?1", [lid])?;
        Ok(())
    }

    pub fn name(&self, jid: &str, name: &str, rank: i64) -> Result<()> {
        let name = name.trim();
        // The phone sends "-" for a contact without a push name.
        if name.is_empty() || name == "-" || jid == ME {
            return Ok(());
        }
        self.db.execute(
            "INSERT INTO names(jid, name, rank) VALUES(?1, ?2, ?3)
             ON CONFLICT(jid) DO UPDATE SET name = excluded.name, rank = excluded.rank WHERE excluded.rank >= rank",
            params![self.canon(jid)?, name, rank],
        )?;
        Ok(())
    }

    /// `sender` is ignored for an outgoing message.
    pub fn message(&self, chat: &str, id: &str, sender: &str, from_me: bool, ts: i64, text: &str) -> Result<()> {
        let sender = if from_me { ME.to_string() } else { self.canon(sender)? };
        let n = self.db.execute(
            "INSERT OR IGNORE INTO messages(chat, sender, id, from_me, ts, text) VALUES(?1, ?2, ?3, ?4, ?5, ?6)",
            params![self.canon(chat)?, sender, id, from_me, ts, text],
        )?;
        self.added.set(self.added.get() + n);
        Ok(())
    }

    /// The file of one message. The arguments are those of [Self::message] for that message.
    pub fn file(&self, chat: &str, id: &str, sender: &str, from_me: bool, f: &FileRef) -> Result<()> {
        let sender = if from_me { ME.to_string() } else { self.canon(sender)? };
        self.db.execute(
            "INSERT OR IGNORE INTO files(chat, sender, id, name, kind, path, key, sha, enc_sha, length)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![self.canon(chat)?, sender, id, f.name, f.kind, f.path, f.key, f.sha, f.enc_sha, f.length as i64],
        )?;
        Ok(())
    }

    /// The newest file of a chat. With a name, the newest document whose name contains it.
    /// A picture has no name of its own, so only its whole file name selects it. A whole name
    /// wins over a newer document that only contains it.
    pub fn newest_file(&self, chat: &str, name: Option<&str>) -> Result<Option<FileRef>> {
        let found = self.db.query_row(
            "SELECT f.name, f.kind, f.path, f.key, f.sha, f.enc_sha, f.length
             FROM messages m JOIN files f ON f.chat = m.chat AND f.sender = m.sender AND f.id = m.id
             WHERE m.chat = ?1 AND (?2 IS NULL OR (f.kind = 'document' AND instr(lower(f.name), lower(?2)) > 0) OR lower(f.name) = lower(?2))
             ORDER BY (?2 IS NOT NULL AND lower(f.name) = lower(?2)) DESC, m.ts DESC, m.rowid DESC LIMIT 1",
            params![chat, name],
            |r| {
                Ok(FileRef {
                    name: r.get(0)?,
                    kind: r.get(1)?,
                    path: r.get(2)?,
                    key: r.get(3)?,
                    sha: r.get(4)?,
                    enc_sha: r.get(5)?,
                    length: r.get::<_, i64>(6)? as u64,
                })
            },
        );
        match found {
            Ok(f) => Ok(Some(f)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub fn batch(&self, work: impl FnOnce() -> Result<()>) -> Result<()> {
        self.db.execute_batch("BEGIN")?;
        let before = self.added.get();
        let done = work();
        if done.is_err() {
            self.added.set(before);
        }
        self.db.execute_batch(if done.is_ok() { "COMMIT" } else { "ROLLBACK" })?;
        done
    }

    pub fn count(&self) -> Result<i64> {
        Ok(self.db.query_row("SELECT count(*) FROM messages", [], |r| r.get(0))?)
    }

    /// (when, label, jid) for the chats with the newest messages.
    pub fn chats(&self, limit: u32) -> Result<Vec<(String, String, String)>> {
        let mut q = self.db.prepare(
            "SELECT datetime(max(m.ts), 'unixepoch', 'localtime'), coalesce(n.name, ''), m.chat
             FROM messages m LEFT JOIN names n ON n.jid = m.chat
             GROUP BY m.chat ORDER BY max(m.ts) DESC LIMIT ?1",
        )?;
        let rows = q.query_map([limit], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn read(&self, chat: &str, limit: u32) -> Result<Vec<Row>> {
        let mut q = self.db.prepare(
            "SELECT datetime(m.ts, 'unixepoch', 'localtime'),
                    CASE WHEN m.from_me THEN 'me' ELSE coalesce(n.name, m.sender) END,
                    CASE WHEN f.kind = 'image' THEN '<image> ' || f.name || substr(m.text, 8) ELSE m.text END
             FROM messages m LEFT JOIN names n ON n.jid = m.sender
             LEFT JOIN files f ON f.chat = m.chat AND f.sender = m.sender AND f.id = m.id
             WHERE m.chat = ?1 ORDER BY m.ts DESC, m.rowid DESC LIMIT ?2",
        )?;
        let rows = q.query_map(params![chat, limit], |r| Ok(Row { when: r.get(0)?, sender: r.get(1)?, text: r.get(2)? }))?;
        let mut rows: Vec<Row> = rows.collect::<rusqlite::Result<_>>()?;
        rows.reverse();
        Ok(rows)
    }

    /// (jid, name, exact, trusted) for the names of this rank that contain `target`.
    /// A push name counts only when a chat with that person exists.
    /// A saved name is trusted. A push name is trusted when the owner wrote in that chat at least three times:
    /// one answer to a stranger, or one send to a wrong number, is not enough.
    fn named(&self, target: &str, rank: i64) -> Result<Vec<Hit>> {
        let like = format!("%{}%", target.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_"));
        let mut q = self.db.prepare(
            "SELECT jid, replace(name, char(10), ' '), name = ?2 COLLATE NOCASE,
                    rank = 2 OR (jid NOT LIKE '%@g.us' AND (SELECT count(*) FROM messages m WHERE m.chat = names.jid AND m.from_me) >= 3)
             FROM names
             WHERE name LIKE ?1 ESCAPE '\\' AND rank = ?3 AND (rank = 2 OR jid IN (SELECT chat FROM messages))",
        )?;
        let rows = q.query_map(params![like, target, rank], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// An address, a phone number that starts with "+", or a name.
    /// A saved name wins over a push name, which the sender chooses.
    /// `strict` is for a send: the full name of a trusted chat, and no other chat with exactly that name.
    /// Other people choose push names and group subjects, so they must not shadow a name that the owner knows.
    pub fn resolve(&self, target: &str, strict: bool) -> Result<String> {
        let target = target.trim();
        if target.is_empty() {
            bail!("the chat is empty.");
        }
        if let Some((user, server)) = target.split_once('@')
            && !target.contains(char::is_whitespace)
        {
            let ok = !user.is_empty()
                && match server {
                    "s.whatsapp.net" | "lid" => user.chars().all(|c| c.is_ascii_digit()),
                    "g.us" => user.chars().all(|c| c.is_ascii_digit() || c == '-'),
                    _ => false,
                };
            if !ok {
                bail!("{target:?} is not a chat address.");
            }
            return self.canon(target);
        }
        if let Some(number) = target.strip_prefix('+') {
            let digits: String = number.chars().filter(|c| !matches!(c, ' ' | '-')).collect();
            if digits.len() >= 7 && digits.chars().all(|c| c.is_ascii_digit()) && !digits.starts_with('0') {
                return Ok(format!("{digits}@s.whatsapp.net"));
            }
            bail!("{target:?} is not a phone number in international format.");
        }
        let list = |hits: &[Hit]| -> String {
            hits.iter().take(10).map(|(j, n, ..)| format!("  {n}  ({j})")).collect::<Vec<_>>().join("\n")
        };
        let saved = self.named(target, CONTACT)?;
        let pushed = self.named(target, PUSH)?;
        if strict {
            // One exact trusted name, and nothing else with exactly that name.
            let exact: Vec<_> = saved.iter().chain(&pushed).filter(|h| h.2).collect();
            return match (exact.as_slice(), exact.iter().filter(|h| h.3).count()) {
                // Other people choose group subjects and push names. Such a name must not take a send that fits another name too.
                ([one], 1) if (one.0.ends_with("@g.us") || pushed.contains(one)) && saved.len() + pushed.len() > 1 => {
                    let all: Vec<_> = saved.iter().chain(&pushed).cloned().collect();
                    bail!("{target:?} is a name that other people chose, and part of other names. Use the address:\n{}", list(&all))
                }
                ([one], 1) => Ok(one.0.clone()),
                ([], _) if saved.is_empty() && pushed.is_empty() => {
                    bail!("no chat matches {target:?}. Use a number that starts with \"+\", or run `whatup chats`.")
                }
                ([], _) => {
                    let all: Vec<_> = saved.iter().chain(&pushed).cloned().collect();
                    bail!("a send needs the full name or the address. {target:?} is part of:\n{}", list(&all))
                }
                ([_], _) => bail!("{target:?} matches only a name that the other person chose, and you wrote to them fewer than three times. Use the address to be sure:\n{}", list(&pushed)),
                (many, _) => {
                    let all: Vec<_> = many.iter().map(|h| (*h).clone()).collect();
                    bail!("{target:?} is the name of {} chats. Use the address:\n{}", all.len(), list(&all))
                }
            };
        }
        let hits = if saved.is_empty() { pushed } else { saved };
        let exact: Vec<_> = hits.iter().filter(|h| h.2).collect();
        match (hits.as_slice(), exact.as_slice()) {
            ([], _) => bail!("no chat matches {target:?}. Run `whatup chats`."),
            ([one], _) => Ok(one.0.clone()),
            (_, [one]) => Ok(one.0.clone()),
            (many, _) => bail!("{target:?} matches {} chats. Be more specific:\n{}", many.len(), list(many)),
        }
    }

    pub fn label(&self, jid: &str) -> Result<String> {
        let name = self.db.query_row("SELECT name FROM names WHERE jid = ?1", [jid], |r| r.get::<_, String>(0));
        match name {
            Ok(n) => Ok(format!("{n} ({jid})")),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(jid.to_string()),
            Err(e) => Err(e.into()),
        }
    }
}
