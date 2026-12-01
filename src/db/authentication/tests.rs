use super::*;

#[test]
fn future_and_malformed_session_timestamps_are_rejected() {
    let db = Database::open(":memory:").unwrap();
    for (token, created_at) in [
        (
            "future",
            (Utc::now() + ChronoDuration::hours(1)).to_rfc3339(),
        ),
        ("malformed", "invalid timestamp".into()),
    ] {
        db.create_session(token).unwrap();
        let stored = session_token_storage_key(token);
        db.conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE auth_sessions SET created_at = ?1 WHERE token = ?2;",
                params![created_at, stored],
            )
            .unwrap();
        assert!(!db.is_session_valid(token).unwrap(), "{token}");
        assert!(!db.session_recently_validated(token), "{token}");
    }
}

#[test]
fn session_cache_respects_expiry_and_clock_rollback() {
    let db = Database::open(":memory:").unwrap();
    db.create_session("near-expiry").unwrap();
    let now = Utc::now();
    let expires_at = now + ChronoDuration::hours(1);
    let created_at = expires_at - SESSION_MAX_AGE;
    let stored = session_token_storage_key("near-expiry");
    db.conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE auth_sessions SET created_at = ?1 WHERE token = ?2;",
            params![super::super::format_sqlite_timestamp(created_at), stored],
        )
        .unwrap();
    assert!(db.is_session_valid("near-expiry").unwrap());
    assert!(db.session_cache.hit("near-expiry", now));
    // Advance the wall clock across expiry without waiting for the monotonic TTL.
    assert!(!db.session_cache.hit("near-expiry", expires_at));
    assert!(!db
        .session_cache
        .hit("near-expiry", created_at - ChronoDuration::nanoseconds(1)));

    db.session_cache
        .0
        .lock()
        .unwrap()
        .get_mut("near-expiry")
        .unwrap()
        .validated_at = Instant::now() - SESSION_CACHE_TTL;
    assert!(!db.session_cache.hit("near-expiry", now));
}

#[test]
fn logout_and_clear_invalidate_the_validation_cache_immediately() {
    let db = Database::open(":memory:").unwrap();
    for token in ["a", "b"] {
        db.create_session(token).unwrap();
        assert!(db.is_session_valid(token).unwrap());
        assert!(db.session_recently_validated(token));
    }
    db.delete_session("a").unwrap();
    assert!(!db.session_recently_validated("a"));
    assert!(db.session_recently_validated("b"));
    db.clear_all_sessions().unwrap();
    assert!(!db.session_recently_validated("b"));
}

#[test]
fn replacing_a_session_does_not_keep_a_stale_cache_entry() {
    let db = Database::open(":memory:").unwrap();
    db.create_session("a").unwrap();
    assert!(db.is_session_valid("a").unwrap());
    db.create_session("a").unwrap();
    assert!(!db.session_recently_validated("a"));
}

#[test]
fn create_session_prunes_expired_rows_best_effort() {
    let db = Database::open(":memory:").unwrap();
    db.create_session("expired").unwrap();
    db.create_session("active").unwrap();
    let expired_key = session_token_storage_key("expired");
    db.conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE auth_sessions SET created_at = ?1 WHERE token = ?2;",
            params![
                (Utc::now() - ChronoDuration::hours(25)).to_rfc3339(),
                expired_key
            ],
        )
        .unwrap();
    db.create_session("fresh").unwrap();
    let remaining: i64 = db
        .conn
        .lock()
        .unwrap()
        .query_row("SELECT COUNT(*) FROM auth_sessions", [], |row| row.get(0))
        .unwrap();
    assert_eq!(remaining, 2);
    assert!(db.is_session_valid("active").unwrap());
    assert!(db.is_session_valid("fresh").unwrap());

    let active_key = session_token_storage_key("active");
    db.conn
        .lock()
        .unwrap()
        .execute(
            "UPDATE auth_sessions SET created_at = '2000-01-01T00:00:00Z' WHERE token = ?1;",
            params![active_key],
        )
        .unwrap();
    db.conn
        .lock()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER reject_session_delete BEFORE DELETE ON auth_sessions
             BEGIN SELECT RAISE(ABORT, 'cleanup blocked'); END;",
        )
        .unwrap();
    db.create_session("after-trigger").unwrap();
    assert!(db.is_session_valid("after-trigger").unwrap());
}

#[test]
fn delete_session_skips_write_when_token_is_absent() {
    let db = Database::open(":memory:").unwrap();
    db.create_session("present").unwrap();
    db.conn
        .lock()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_session_delete BEFORE DELETE ON auth_sessions
             BEGIN SELECT RAISE(ABORT, 'delete executed'); END;",
        )
        .unwrap();
    db.delete_session("absent").unwrap();
    assert!(db.delete_session("present").is_err());
}

#[test]
fn create_session_caps_active_sessions_at_128_and_bounds_session_cache() {
    let db = Database::open(":memory:").unwrap();
    for i in 0..135 {
        let tok = format!("tok-{i:03}");
        db.create_session(&tok).unwrap();
        assert!(db.is_session_valid(&tok).unwrap());
        assert!(db.session_cache.0.lock().unwrap().len() <= SESSION_CACHE_PRUNE_AT);
    }
    let remaining: i64 = db
        .conn
        .lock()
        .unwrap()
        .query_row("SELECT COUNT(*) FROM auth_sessions", [], |row| row.get(0))
        .unwrap();
    assert_eq!(remaining, 128);
    for evicted_idx in 0..7 {
        let tok = format!("tok-{evicted_idx:03}");
        assert!(!db.session_recently_validated(&tok));
        assert!(!db.is_session_valid(&tok).unwrap());
    }
    assert!(db.is_session_valid("tok-134").unwrap());
}
