//! Durable daemon event queue (T01 slice 2): the store primitives the
//! slice-3 dispatcher will consume. No dispatcher, daemon, socket, or
//! ingress behaviour lives here.
//!
//! All timestamp columns (`available_at`, `claimed_at`, `lease_until`,
//! `created_at`, `done_at`) are unix epoch seconds, matching
//! [`super::now_unix`] and every other store table. Callers pass
//! `now` explicitly to the time-dependent transitions so behaviour is
//! deterministic under test; enqueue takes its timestamps on
//! [`NewEvent`] for the same reason (mirroring how callers build a
//! [`super::JobRecord`] with `created_at: now_unix()`).
//!
//! Status transitions (the only ones this module performs):
//!
//! ```text
//! enqueue:            (new row)  -> pending    attempts=0, no lease
//! claim_batch:        pending    -> claimed    claimed_at=now,
//!                                              lease_until=now+lease_secs
//!                         (only when available_at <= now; attempts unchanged)
//! complete_event:     claimed    -> done       done_at=now, lease cleared
//! retry_event:        claimed    -> pending    attempts+=1, last_error set,
//!                                              available_at=caller-supplied
//!                                              (lease cleared)
//!                   claimed    -> dead         same, when the incremented
//!                                              attempts reaches max_attempts
//!                                              (available_at left unchanged;
//!                                              dead is never claimed again)
//! fail_event:         claimed    -> failed     attempts+=1, last_error set,
//!                                              lease cleared (terminal, no retry)
//! release_claimed_event:
//!                     claimed    -> pending    lease cleared, attempts and
//!                                              available_at unchanged (the
//!                                              dispatcher's pause skip: a
//!                                              paused run's event goes back
//!                                              exactly as it was)
//! reclaim_expired_leases:
//!                     claimed    -> pending    when lease_until <= now,
//!                                              lease cleared, attempts unchanged
//! ```
//!
//! `done`, `failed`, and `dead` are terminal: no transition leaves
//! them, and `claim_batch` never returns them. Every transition is
//! guarded on its source status (`WHERE status='claimed'` etc.) and
//! reports whether it fired (`bool`), so a stale caller cannot
//! resurrect or double-advance a row — the same persist-intent →
//! act → mark-delivered discipline as the job ledger in
//! [`super::jobs`], with `dedup_key UNIQUE` providing the
//! at-least-once + idempotent-handler dedup of T01 D3.

use super::{Db, SqliteStoreError};
use rusqlite::{params, OptionalExtension};

pub const EVENT_STATUS_PENDING: &str = "pending";
pub const EVENT_STATUS_CLAIMED: &str = "claimed";
pub const EVENT_STATUS_DONE: &str = "done";
pub const EVENT_STATUS_FAILED: &str = "failed";
pub const EVENT_STATUS_DEAD: &str = "dead";

/// Card default for `events.max_attempts` (`EMBER_EVENT_MAX_ATTEMPTS`).
pub const DEFAULT_EVENT_MAX_ATTEMPTS: i64 = 5;
/// Card default lease (`EMBER_EVENT_LEASE_SECS`, T01 config section).
pub const DEFAULT_EVENT_LEASE_SECS: i64 = 300;
/// Backoff base: `min(2^attempt * 5s, 10min)` (T01 config section).
pub const EVENT_BACKOFF_BASE_SECS: i64 = 5;
pub const EVENT_BACKOFF_MAX_SECS: i64 = 600;

/// One row of the `events` table (migration 0004).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventRecord {
    pub id: i64,
    /// NULL for global/system events. No FK: `runs` is T03.
    pub run_id: Option<String>,
    pub kind: String,
    pub payload_json: String,
    pub dedup_key: String,
    pub status: String, // pending|claimed|done|failed|dead
    pub attempts: i64,
    pub max_attempts: i64,
    pub available_at: i64,
    pub claimed_at: Option<i64>,
    pub lease_until: Option<i64>,
    pub last_error: Option<String>,
    pub created_at: i64,
    pub done_at: Option<i64>,
}

/// A not-yet-persisted event. `available_at: None` means "due at
/// `created_at`"; `max_attempts: None` means the card default (5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewEvent {
    pub run_id: Option<String>,
    pub kind: String,
    pub payload_json: String,
    pub dedup_key: String,
    pub max_attempts: Option<i64>,
    pub available_at: Option<i64>,
    pub created_at: i64,
}

impl NewEvent {
    /// An event due immediately at `now` with default attempts.
    pub fn new(
        run_id: Option<String>,
        kind: impl Into<String>,
        payload_json: impl Into<String>,
        dedup_key: impl Into<String>,
        now: i64,
    ) -> Self {
        NewEvent {
            run_id,
            kind: kind.into(),
            payload_json: payload_json.into(),
            dedup_key: dedup_key.into(),
            max_attempts: None,
            available_at: None,
            created_at: now,
        }
    }
}

/// Outcome of [`Db::enqueue_event`]: the row was inserted (with its
/// id), or a row with the same `dedup_key` already existed in some
/// status and nothing was written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EnqueueResult {
    Inserted(i64),
    Duplicate,
}

/// Retry backoff in seconds: `min(2^attempts * 5s, 10min)` where
/// `attempts` is the attempts count *after* the increment performed
/// by [`Db::retry_event`] (so the first failure, attempts=1, waits
/// 10s; attempts 2..=6 wait 20/40/80/160/320s; 7+ is capped at 600s).
/// Attempts <= 0 (not producible by `retry_event`) yields the base 5s.
pub fn event_retry_backoff_secs(attempts: i64) -> i64 {
    if attempts <= 0 {
        return EVENT_BACKOFF_BASE_SECS;
    }
    if attempts >= 7 {
        // 2^7 * 5 = 640 already exceeds the 10-minute cap; larger
        // exponents stay capped (and cannot overflow).
        return EVENT_BACKOFF_MAX_SECS;
    }
    EVENT_BACKOFF_BASE_SECS << attempts
}

/// `available_at` for an event whose attempts count just became
/// `attempts`: `now + event_retry_backoff_secs(attempts)`.
pub fn event_retry_available_at(now: i64, attempts: i64) -> i64 {
    now.saturating_add(event_retry_backoff_secs(attempts))
}

fn parse_positive_setting(value: Option<&str>, fallback: i64) -> i64 {
    value
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(fallback)
}

/// Pure parse of `EMBER_EVENT_LEASE_SECS` (default 300): a missing,
/// unparsable, or non-positive value falls back to the default.
pub fn event_lease_secs_setting(value: Option<&str>) -> i64 {
    parse_positive_setting(value, DEFAULT_EVENT_LEASE_SECS)
}

/// Pure parse of `EMBER_EVENT_MAX_ATTEMPTS` (default 5).
pub fn event_max_attempts_setting(value: Option<&str>) -> i64 {
    parse_positive_setting(value, DEFAULT_EVENT_MAX_ATTEMPTS)
}

/// `EMBER_EVENT_LEASE_SECS` from the environment (default 300).
pub fn configured_event_lease_secs() -> i64 {
    event_lease_secs_setting(std::env::var("EMBER_EVENT_LEASE_SECS").ok().as_deref())
}

/// `EMBER_EVENT_MAX_ATTEMPTS` from the environment (default 5).
pub fn configured_event_max_attempts() -> i64 {
    event_max_attempts_setting(std::env::var("EMBER_EVENT_MAX_ATTEMPTS").ok().as_deref())
}

const EVENT_COLUMNS: &str = "id, run_id, kind, payload_json, dedup_key, status, \
     attempts, max_attempts, available_at, claimed_at, lease_until, last_error, \
     created_at, done_at";

fn event_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<EventRecord> {
    Ok(EventRecord {
        id: row.get(0)?,
        run_id: row.get(1)?,
        kind: row.get(2)?,
        payload_json: row.get(3)?,
        dedup_key: row.get(4)?,
        status: row.get(5)?,
        attempts: row.get(6)?,
        max_attempts: row.get(7)?,
        available_at: row.get(8)?,
        claimed_at: row.get(9)?,
        lease_until: row.get(10)?,
        last_error: row.get(11)?,
        created_at: row.get(12)?,
        done_at: row.get(13)?,
    })
}

impl Db {
    /// Persist a new event as `pending`. `INSERT OR IGNORE` against
    /// the `dedup_key UNIQUE` constraint makes re-enqueueing the same
    /// key (in any status, including after a claim) a no-op reported
    /// as [`EnqueueResult::Duplicate`] — at-least-once producers stay
    /// safe, handlers stay idempotent (T01 D3).
    pub fn enqueue_event(&self, ev: &NewEvent) -> Result<EnqueueResult, SqliteStoreError> {
        let conn = self.lock()?;
        let n = conn.execute(
            "INSERT OR IGNORE INTO events \
             (run_id, kind, payload_json, dedup_key, status, attempts, max_attempts, available_at, created_at) \
             VALUES (?1,?2,?3,?4,'pending',0,?5,?6,?7)",
            params![
                ev.run_id,
                ev.kind,
                ev.payload_json,
                ev.dedup_key,
                ev.max_attempts.unwrap_or(DEFAULT_EVENT_MAX_ATTEMPTS),
                ev.available_at.unwrap_or(ev.created_at),
                ev.created_at,
            ],
        )?;
        Ok(if n == 1 {
            EnqueueResult::Inserted(conn.last_insert_rowid())
        } else {
            EnqueueResult::Duplicate
        })
    }

    pub fn get_event(&self, event_id: i64) -> Result<Option<EventRecord>, SqliteStoreError> {
        let conn = self.lock()?;
        let sql = format!("SELECT {EVENT_COLUMNS} FROM events WHERE id=?1");
        let row = conn
            .query_row(&sql, params![event_id], event_from_row)
            .optional()?;
        Ok(row)
    }

    /// List the newest events for daemon status/control output.
    pub fn recent_events(&self, limit: usize) -> Result<Vec<EventRecord>, SqliteStoreError> {
        let conn = self.lock()?;
        let sql = format!("SELECT {EVENT_COLUMNS} FROM events ORDER BY id DESC LIMIT ?1");
        let mut statement = conn.prepare(&sql)?;
        let rows = statement.query_map(
            params![limit.min(i64::MAX as usize) as i64],
            event_from_row,
        )?;
        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    /// Return counts grouped by queue status.
    pub fn event_status_counts(
        &self,
    ) -> Result<std::collections::BTreeMap<String, i64>, SqliteStoreError> {
        let conn = self.lock()?;
        let mut statement = conn.prepare("SELECT status, COUNT(*) FROM events GROUP BY status")?;
        let rows = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        rows.collect::<Result<std::collections::BTreeMap<_, _>, _>>()
            .map_err(Into::into)
    }

    /// Claim up to `limit` due events in ONE transaction: a single
    /// `UPDATE … RETURNING` whose `IN` subquery selects only
    /// `pending` rows with `available_at <= now`, ordered by
    /// `(available_at, id)`, and stamps `claimed_at=now` /
    /// `lease_until=now+lease_secs` (T01 D4 leases, not locks).
    /// Because the status flip and the row return are one atomic
    /// statement, two claims can never return the same event.
    /// Attempts are not incremented here — that happens on failure
    /// (`retry_event`/`fail_event`). `limit == 0` claims nothing.
    /// Returned rows are sorted by `(available_at, id)` regardless
    /// of `RETURNING` order.
    pub fn claim_batch(
        &self,
        limit: usize,
        now: i64,
        lease_secs: i64,
    ) -> Result<Vec<EventRecord>, SqliteStoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let sql = format!(
            "UPDATE events SET status='claimed', claimed_at=?1, lease_until=?2 \
             WHERE id IN (\
                 SELECT id FROM events \
                 WHERE status='pending' AND available_at<=?1 \
                 ORDER BY available_at ASC, id ASC LIMIT ?3\
             ) \
             RETURNING {EVENT_COLUMNS}"
        );
        let mut stmt = tx.prepare(&sql)?;
        let rows = stmt.query_map(
            params![now, now.saturating_add(lease_secs), limit as i64],
            event_from_row,
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        drop(stmt);
        tx.commit()?;
        out.sort_by_key(|ev| (ev.available_at, ev.id));
        Ok(out)
    }

    /// `claimed -> done`: stamps `done_at=now` and clears the lease.
    /// Returns true iff the event was `claimed`.
    pub fn complete_event(&self, event_id: i64, now: i64) -> Result<bool, SqliteStoreError> {
        let conn = self.lock()?;
        let n = conn.execute(
            "UPDATE events SET status='done', done_at=?2, claimed_at=NULL, lease_until=NULL \
             WHERE id=?1 AND status='claimed'",
            params![event_id, now],
        )?;
        Ok(n == 1)
    }

    /// `claimed -> pending` (or `-> dead` once the incremented
    /// attempts reach `max_attempts`): records `last_error`, sets
    /// `available_at` to the caller-supplied retry time (typically
    /// [`event_retry_available_at`]), and clears the lease. On the
    /// dead transition `available_at` is left unchanged — dead rows
    /// are never claimed again regardless. Returns true iff the
    /// event was `claimed`.
    pub fn retry_event(
        &self,
        event_id: i64,
        error: &str,
        available_at: i64,
    ) -> Result<bool, SqliteStoreError> {
        let conn = self.lock()?;
        let n = conn.execute(
            "UPDATE events SET \
             status=CASE WHEN attempts+1>=max_attempts THEN 'dead' ELSE 'pending' END, \
             attempts=attempts+1, last_error=?2, \
             available_at=CASE WHEN attempts+1>=max_attempts THEN available_at ELSE ?3 END, \
             claimed_at=NULL, lease_until=NULL \
             WHERE id=?1 AND status='claimed'",
            params![event_id, error, available_at],
        )?;
        Ok(n == 1)
    }

    /// `claimed -> failed`: a handler's permanent (non-retryable)
    /// failure. Records `last_error`, counts the attempt, and clears
    /// the lease. `failed` is terminal, like `dead`, but means "not
    /// retryable" rather than "retries exhausted". Returns true iff
    /// the event was `claimed`.
    pub fn fail_event(&self, event_id: i64, error: &str) -> Result<bool, SqliteStoreError> {
        let conn = self.lock()?;
        let n = conn.execute(
            "UPDATE events SET status='failed', attempts=attempts+1, last_error=?2, \
             claimed_at=NULL, lease_until=NULL \
             WHERE id=?1 AND status='claimed'",
            params![event_id, error],
        )?;
        Ok(n == 1)
    }

    /// Return every `claimed` event whose `lease_until <= now` to
    /// `pending`, clearing its lease (attempts and `available_at`
    /// unchanged — lease expiry is a crashed claim, not a handler
    /// failure). Returns how many rows were reclaimed; a second call
    /// at the same `now` reclaims 0. Unexpired leases are untouched.
    pub fn reclaim_expired_leases(&self, now: i64) -> Result<usize, SqliteStoreError> {
        let conn = self.lock()?;
        let n = conn.execute(
            "UPDATE events SET status='pending', claimed_at=NULL, lease_until=NULL \
             WHERE status='claimed' AND lease_until IS NOT NULL AND lease_until<=?1",
            params![now],
        )?;
        Ok(n)
    }

    /// Read a `daemon_state` key (`global_paused`, `instance_pid`,
    /// `instance_started_at`). Used by later slices; the table itself
    /// ships in migration 0004.
    pub fn get_daemon_state(&self, key: &str) -> Result<Option<String>, SqliteStoreError> {
        let conn = self.lock()?;
        let row = conn
            .query_row(
                "SELECT value FROM daemon_state WHERE key=?1",
                params![key],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        Ok(row)
    }

    /// `claimed -> pending` with the lease cleared and attempts /
    /// `available_at` unchanged: hands a claimed event back untouched
    /// (the dispatcher uses this for its pause skip, so a paused
    /// run's events stay `pending`). Returns true iff the event was
    /// `claimed`.
    pub fn release_claimed_event(&self, event_id: i64) -> Result<bool, SqliteStoreError> {
        let conn = self.lock()?;
        let n = conn.execute(
            "UPDATE events SET status='pending', claimed_at=NULL, lease_until=NULL \
             WHERE id=?1 AND status='claimed'",
            params![event_id],
        )?;
        Ok(n == 1)
    }

    /// Upsert a `daemon_state` key.
    pub fn set_daemon_state(&self, key: &str, value: &str) -> Result<(), SqliteStoreError> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO daemon_state (key, value) VALUES (?1,?2) \
             ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    // ---- pause flags (daemon_state) ----
    //
    // `global_paused` is the card's daemon_state key. Run-level pause
    // has no `runs` table until T03 (whose `runs.status='paused'` the
    // slice-5 control commands will own), so slice 3 records it as
    // `run_paused:<run_id>` keys in the same table; the dispatcher
    // only reads these helpers, so swapping the backing store when
    // T03 lands does not change dispatcher behaviour.

    /// True when the `global_paused` daemon_state key is set ("1"/"true").
    pub fn is_global_paused(&self) -> Result<bool, SqliteStoreError> {
        Ok(daemon_state_truthy(
            self.get_daemon_state("global_paused")?.as_deref(),
        ))
    }

    pub fn set_global_paused(&self, paused: bool) -> Result<(), SqliteStoreError> {
        self.set_daemon_state("global_paused", if paused { "1" } else { "0" })
    }

    /// True when `run_paused:<run_id>` is set ("1"/"true").
    pub fn is_run_paused(&self, run_id: &str) -> Result<bool, SqliteStoreError> {
        Ok(daemon_state_truthy(
            self.get_daemon_state(&format!("run_paused:{run_id}"))?
                .as_deref(),
        ))
    }

    pub fn set_run_paused(&self, run_id: &str, paused: bool) -> Result<(), SqliteStoreError> {
        self.set_daemon_state(
            &format!("run_paused:{run_id}"),
            if paused { "1" } else { "0" },
        )
    }
}

fn daemon_state_truthy(value: Option<&str>) -> bool {
    matches!(value, Some("1") | Some("true"))
}
