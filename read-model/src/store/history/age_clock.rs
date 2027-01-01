//! The time the age limit is measured with
//! (<https://github.com/nanobpm/nano-bpm/issues/4770>).
//!
//! The wall clock can be wrong, and one wrong reading must not delete history.
//! So the time used here is the wall clock less every jump forwards that has
//! not proven itself: a jump counts only once the node has run for a whole age
//! limit since. Time the node was not running looks like a jump and is treated
//! as one, which keeps history longer, never shorter.
//!
//! Why nothing goes early, for a unit that ended when the wall clock said `s`:
//! the time used never runs ahead of the wall clock, so it was at most `s`
//! then, and it advances no faster than the node runs. When a withheld jump is
//! released, either it was already part of `s`, or the unit is as old as the
//! limit in running time alone. This also covers a clock that was behind when
//! the unit ended: setting it right again is a jump forwards.
//!
//! Two things the jumps alone do not cover:
//! - The limit can be raised later. The jumps that a shorter one released are
//!   therefore kept as one, and withheld again until the longer one has passed.
//! - The clock can jump and come back between two readings, and an instance that
//!   ended in between has a wrong end. So each segment also records the running
//!   time of its last hand-off ([`handed_off`]), and stays until the node has run
//!   for the limit since. Without an age limit, or in a release that has none,
//!   nothing watches the clock; what was handed off then counts as handed off
//!   when the clock is watched again ([`resume`]).

use rusqlite::{Connection, OptionalExtension};

use super::split::Split;
use super::{HistoryError, hot};
use crate::hold::Timer;
use crate::store::{ReadStore, now_ms};

pub(super) const DDL: &str = "
-- Jumps of the wall clock that are not trusted yet, see `age_clock.rs`.
CREATE TABLE IF NOT EXISTS split_clock_jumps (at INTEGER PRIMARY KEY, ms INTEGER NOT NULL);
-- The running time at the hand-off of batch `seq`, the last one to a segment.
CREATE TABLE IF NOT EXISTS split_segment_ran (
    segment INTEGER PRIMARY KEY, seq INTEGER NOT NULL, ran INTEGER NOT NULL
);
";

/// Jumps are recorded in steps of this part of the limit, so that there are
/// only a few of them however often the clock is corrected.
const STEPS: u64 = 16;
/// A smaller difference is not worth a write of its own.
const JUMP_MS: u64 = 1_000;
/// How much running time a crash may lose. It counts as a jump then.
const SAVE_EVERY_MS: u64 = 60_000;

/// Records that `segment` took batch `seq` when the node had run for `ran`. What
/// is not recorded, or is for an earlier batch, was handed off unwatched.
pub(super) fn handed_off(
    conn: &Connection,
    segment: u64,
    seq: u64,
    ran: u64,
) -> rusqlite::Result<()> {
    conn.prepare_cached("INSERT OR REPLACE INTO split_segment_ran VALUES (?1, ?2, ?3)")?
        .execute([segment as i64, seq as i64, ran as i64])?;
    Ok(())
}

/// The clock is watched from `ran` on: what was handed off while it was not
/// counts as handed off now. That includes what a release without an age limit
/// wrote, which the number of the last batch shows.
fn resume(conn: &Connection, ran: u64) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO split_segment_ran \
         SELECT s.id, s.last_seq, ?1 FROM split_segments s \
         WHERE NOT EXISTS (SELECT 1 FROM split_segment_ran r \
                           WHERE r.segment = s.id AND r.seq = s.last_seq)",
        [ran as i64],
    )?;
    Ok(())
}

/// When `segment` took its last batch `seq`; `None` when nobody watched.
pub(super) fn handed_off_at(
    conn: &Connection,
    segment: u64,
    seq: u64,
) -> rusqlite::Result<Option<u64>> {
    conn.prepare_cached("SELECT ran FROM split_segment_ran WHERE segment = ?1 AND seq = ?2")?
        .query_row([segment as i64, seq as i64], |r| {
            r.get::<_, i64>(0).map(|r| r as u64)
        })
        .optional()
}

/// Forgets a dropped segment.
pub(super) fn forget(conn: &Connection, segment: u64) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM split_segment_ran WHERE segment = ?1",
        [segment as i64],
    )?;
    Ok(())
}

/// Forgets the segments that a release without this table dropped.
pub(super) fn forget_unlisted(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM split_segment_ran WHERE segment NOT IN (SELECT id FROM split_segments)",
        [],
    )?;
    Ok(())
}

/// The time to measure ages with.
#[derive(Debug, Clone, Copy)]
pub(super) struct AgeNow {
    /// For end dates.
    pub(super) wall: u64,
    /// For [`handed_off_at`].
    pub(super) ran: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Jump {
    /// The running time by which it had happened.
    at: u64,
    ms: u64,
}

/// All times in milliseconds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AgeClock {
    /// The last reading of the wall clock.
    wall: u64,
    /// How long nodes with this store have run and watched the clock.
    ran: u64,
    /// Oldest first.
    jumps: Vec<Jump>,
    /// Those that proved themselves, as one at the time of the latest. A limit
    /// that is longer than the one they passed withholds them again.
    released: Jump,
}

impl AgeClock {
    /// `known` is a time the wall clock has provably shown before.
    fn new(known: u64) -> Self {
        Self {
            wall: known,
            ran: 0,
            jumps: Vec::new(),
            released: Jump::default(),
        }
    }

    /// Takes in that the wall clock shows `wall`, `ran` after the last reading.
    fn observe(&mut self, wall: u64, ran: u64, limit: u64) {
        let expected = self.wall.saturating_add(ran);
        self.ran = self.ran.saturating_add(ran);
        self.wall = wall;
        if wall > expected {
            self.withhold(wall - expected, limit);
        } else {
            self.take_back(expected - wall);
        }
        let (ran, released) = (self.ran, &mut self.released);
        self.jumps.retain(|j| {
            let keep = j.at.saturating_add(limit) > ran;
            if !keep {
                released.at = released.at.max(j.at);
                released.ms = released.ms.saturating_add(j.ms);
            }
            keep
        });
    }

    fn withhold(&mut self, ms: u64, limit: u64) {
        let step = (limit / STEPS).max(1);
        // Rounded up: later than it happened is the safe side.
        let at = (self.ran / step).saturating_add(1).saturating_mul(step);
        match self.jumps.last_mut() {
            Some(last) if last.at >= at => last.ms = last.ms.saturating_add(ms),
            _ => self.jumps.push(Jump { at, ms }),
        }
    }

    /// A jump backwards undoes the latest ones forwards.
    fn take_back(&mut self, mut ms: u64) {
        while ms > 0
            && let Some(last) = self.jumps.last_mut()
        {
            let undone = last.ms.min(ms);
            last.ms -= undone;
            ms -= undone;
            if last.ms == 0 {
                self.jumps.pop();
            }
        }
    }

    fn now(&self, limit: u64) -> u64 {
        let again = Some(self.released).filter(|j| j.at.saturating_add(limit) > self.ran);
        let withheld = self.jumps.iter().chain(&again).map(|j| j.ms);
        self.wall
            .saturating_sub(withheld.fold(0, u64::saturating_add))
    }

    fn load(conn: &Connection) -> rusqlite::Result<Option<Self>> {
        let wall = hot::control(conn, "clock_wall")? as u64;
        if wall == 0 {
            return Ok(None);
        }
        Ok(Some(Self {
            wall,
            ran: hot::control(conn, "clock_ran")? as u64,
            jumps: conn
                .prepare_cached("SELECT at, ms FROM split_clock_jumps ORDER BY at")?
                .query_map([], |r| {
                    Ok(Jump {
                        at: r.get::<_, i64>(0)? as u64,
                        ms: r.get::<_, i64>(1)? as u64,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?,
            released: Jump {
                at: hot::control(conn, "clock_released_at")? as u64,
                ms: hot::control(conn, "clock_released_ms")? as u64,
            },
        }))
    }

    fn save(&self, conn: &Connection) -> rusqlite::Result<()> {
        hot::set(conn, "clock_wall", self.wall as i64)?;
        hot::set(conn, "clock_ran", self.ran as i64)?;
        hot::set(conn, "clock_released_at", self.released.at as i64)?;
        let released = i64::try_from(self.released.ms).unwrap_or(i64::MAX);
        hot::set(conn, "clock_released_ms", released)?;
        conn.execute("DELETE FROM split_clock_jumps", [])?;
        for j in &self.jumps {
            conn.prepare_cached("INSERT INTO split_clock_jumps VALUES (?1, ?2)")?
                .execute([j.at as i64, j.ms as i64])?;
        }
        Ok(())
    }
}

/// The clock as this process last read it.
pub(super) struct Watched {
    clock: AgeClock,
    /// The running time at the last reading, by the process's own clock.
    ticks: u64,
    /// The running time of `clock` that is on disk.
    saved: u64,
}

/// Milliseconds of a clock that nobody can set.
fn ticks() -> u64 {
    static START: std::sync::OnceLock<Timer> = std::sync::OnceLock::new();
    START.get_or_init(Timer::start).elapsed().as_millis() as u64
}

impl Split {
    /// The wall clock, and the running time of this process.
    pub(super) fn read_clocks(&self) -> (u64, u64) {
        #[cfg(test)]
        if let Some(set) = *self.test_clocks.lock().unwrap_or_else(|e| e.into_inner()) {
            return set;
        }
        (now_ms(), ticks())
    }

    /// How long the node has run by now; `None` while there is no age limit.
    pub(super) fn running_time(&self) -> Option<u64> {
        let slot = self.clock.lock().unwrap_or_else(|e| e.into_inner());
        let w = slot.as_ref()?;
        let since = self.read_clocks().1.saturating_sub(w.ticks);
        Some(w.clock.ran.saturating_add(since))
    }
}

impl ReadStore {
    /// Reads the clock and returns the time to measure ages with, `None`
    /// without an age limit. Called on every pass of the mover, so that no
    /// jump goes unseen for long.
    pub(super) fn age_now(&self, split: &Split) -> Result<Option<AgeNow>, HistoryError> {
        let Some(limit) = split.limits().age_limit() else {
            // What happens to the clock from here on is not seen.
            *split.clock.lock().unwrap_or_else(|e| e.into_inner()) = None;
            return Ok(None);
        };
        let mut slot = split.clock.lock().unwrap_or_else(|e| e.into_inner());
        let (wall, ticks) = split.read_clocks();
        let first = slot.is_none();
        let mut w = match slot.take() {
            Some(w) => w,
            None => Watched {
                clock: self.known_clock(split, wall)?,
                ticks,
                saved: 0,
            },
        };
        let ran = ticks.saturating_sub(w.ticks);
        let jumped = wall.abs_diff(w.clock.wall.saturating_add(ran)) >= JUMP_MS;
        w.clock.observe(wall, ran, limit);
        w.ticks = ticks;
        // A jump must not be forgotten: history that ended after a jump
        // backwards looks too old once the clock is right again.
        if first || jumped || w.clock.ran.saturating_sub(w.saved) >= SAVE_EVERY_MS {
            let _write = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            hot::durably(&mut conn, |tx| {
                if first {
                    resume(tx, w.clock.ran)?;
                }
                Ok(w.clock.save(tx)?)
            })?;
            w.saved = w.clock.ran;
        }
        let now = w.clock.now(limit);
        if first || jumped {
            tracing::info!(
                withheld_ms = wall.saturating_sub(now),
                "history age limit: this much of the clock's time is not trusted until the \
                 node has run for the limit"
            );
        }
        // Not kept after an error: the next pass starts from what is on disk.
        let ran = w.clock.ran;
        *slot = Some(w);
        Ok(Some(AgeNow { wall: now, ran }))
    }

    /// The clock as it was left. Without one, the newest end of any history is
    /// the last time the wall clock is known to have shown: were it wrong now,
    /// the first pass with an age limit would delete everything.
    fn known_clock(&self, split: &Split, wall: u64) -> Result<AgeClock, HistoryError> {
        let (segments, committed, mut newest) = {
            let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(clock) = AgeClock::load(&conn)? {
                return Ok(clock);
            }
            let newest: i64 = conn.query_row(
                "SELECT COALESCE(MAX(end_date_ms), 0) FROM process_instances",
                [],
                |r| r.get(0),
            )?;
            (
                hot::segments(&conn)?,
                hot::control(&conn, "committed_seq")? as u64,
                newest,
            )
        };
        for s in segments {
            newest = newest.max(split.store.newest_end(s.id, committed)?.unwrap_or(0));
        }
        newest = newest.max(self.newest_incomplete_end()?.unwrap_or(0));
        let known = u64::try_from(newest).ok().filter(|n| *n > 0);
        Ok(AgeClock::new(known.map_or(wall, |n| n.min(wall))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: u64 = 1_000_000;
    const YEAR: u64 = 365 * 24 * 3_600_000;

    #[test]
    fn a_jump_counts_after_the_limit_of_running_time() {
        let mut c = AgeClock::new(10 * YEAR);
        c.observe(11 * YEAR, 0, LIMIT);
        assert_eq!(c.now(LIMIT), 10 * YEAR);
        c.observe(11 * YEAR + LIMIT - 1, LIMIT - 1, LIMIT);
        assert_eq!(c.now(LIMIT), 10 * YEAR + LIMIT - 1);
        // At the latest one recording step after the limit.
        let late = LIMIT / STEPS + 1;
        c.observe(11 * YEAR + LIMIT - 1 + late, late, LIMIT);
        assert_eq!(c.now(LIMIT), 11 * YEAR + LIMIT - 1 + late);
        assert_eq!(c.jumps, []);
    }

    #[test]
    fn a_jump_that_is_undone_costs_nothing() {
        let mut c = AgeClock::new(10 * YEAR);
        c.observe(11 * YEAR, 0, LIMIT);
        c.observe(10 * YEAR + 5, 5, LIMIT);
        assert_eq!((c.now(LIMIT), c.jumps.len()), (10 * YEAR + 5, 0));
    }

    #[test]
    fn a_longer_limit_withholds_a_released_jump_again() {
        let mut c = AgeClock::new(10 * YEAR);
        c.observe(11 * YEAR, 0, LIMIT);
        c.observe(11 * YEAR + 2 * LIMIT, 2 * LIMIT, LIMIT);
        assert_eq!(c.now(LIMIT), 11 * YEAR + 2 * LIMIT);
        assert_eq!(c.now(30 * LIMIT), 10 * YEAR + 2 * LIMIT);
        c.observe(11 * YEAR + 31 * LIMIT, 29 * LIMIT, 30 * LIMIT);
        assert_eq!(c.now(30 * LIMIT), 11 * YEAR + 31 * LIMIT);
    }

    /// The property the module promises, under random jumps, restarts and
    /// limits: a unit that looks as old as the limit has existed for that long.
    #[test]
    fn nothing_ever_looks_older_than_it_is_by_a_wrong_clock() {
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut random = |below: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % below
        };
        let mut expired = 0;
        for _ in 0..300 {
            let mut real = 0;
            let mut wall = 100 * LIMIT;
            let mut clock = AgeClock::new(wall);
            // (when it ended by the wall clock, and really)
            let mut units = vec![(wall, real)];
            let mut limit = LIMIT;
            for _ in 0..400 {
                let passed = random(LIMIT / 20);
                real += passed;
                wall += passed;
                match random(12) {
                    0 => wall += random(5 * LIMIT),
                    1 => wall -= random(5 * LIMIT).min(wall - 1),
                    2 => wall += random(20),
                    _ => {}
                }
                // Not running, the node does not know how long it was away.
                let ran = if random(15) == 0 { 0 } else { passed };
                if random(40) == 0 {
                    limit = [LIMIT / 4, LIMIT, 3 * LIMIT][random(3) as usize];
                }
                clock.observe(wall, ran, limit);
                // Those a shorter limit recorded are closer together.
                assert!(clock.jumps.len() as u64 <= 12 * STEPS + 2);
                units.retain(|(end, really)| {
                    let old = clock.now(limit).saturating_sub(*end) >= limit;
                    assert!(!old || real - really >= limit, "{clock:?}");
                    expired += u32::from(old);
                    !old
                });
                units.push((wall, real));
            }
        }
        assert!(expired > 1_000, "{expired}");
    }

    #[test]
    fn the_clock_is_read_back_as_it_was_saved() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE split_control (k TEXT PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        conn.execute_batch(DDL).unwrap();
        assert_eq!(AgeClock::load(&conn).unwrap(), None);
        let mut c = AgeClock::new(YEAR);
        for i in 1..5 {
            c.observe(YEAR + i * LIMIT, LIMIT / 5, LIMIT);
        }
        assert!(c.jumps.len() > 1);
        c.released = Jump { at: 5, ms: 7 };
        c.save(&conn).unwrap();
        assert_eq!(AgeClock::load(&conn).unwrap(), Some(c));
    }
}
