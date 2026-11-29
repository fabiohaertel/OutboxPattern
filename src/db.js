import { DatabaseSync } from 'node:sqlite';

const SCHEMA = `
  CREATE TABLE IF NOT EXISTS orders (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    customer    TEXT    NOT NULL,
    amount      REAL    NOT NULL,
    created_at  TEXT    NOT NULL
  );

  CREATE TABLE IF NOT EXISTS outbox (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    aggregate_type TEXT    NOT NULL,
    aggregate_id   INTEGER NOT NULL,
    event_type     TEXT    NOT NULL,
    topic          TEXT    NOT NULL,
    payload        TEXT    NOT NULL,
    created_at     TEXT    NOT NULL,
    published_at   TEXT,
    attempts       INTEGER NOT NULL DEFAULT 0
  );
`;

/**
 * Opens a SQLite database (in-memory by default) and creates the schema.
 * @param {string} [location=':memory:']
 * @returns {DatabaseSync}
 */
export function createDatabase(location = ':memory:') {
  const db = new DatabaseSync(location);
  db.exec(SCHEMA);
  return db;
}

/**
 * Runs `work` inside a single database transaction.
 * Commits if `work` returns normally, rolls back if it throws.
 * @template T
 * @param {DatabaseSync} db
 * @param {() => T} work
 * @returns {T}
 */
export function inTransaction(db, work) {
  db.exec('BEGIN');
  try {
    const result = work();
    db.exec('COMMIT');
    return result;
  } catch (err) {
    db.exec('ROLLBACK');
    throw err;
  }
}
