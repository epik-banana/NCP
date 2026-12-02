package backend

import (
	"database/sql"
	"time"

	_ "modernc.org/sqlite"
)

const schema = `
CREATE TABLE IF NOT EXISTS users (
	id            INTEGER PRIMARY KEY AUTOINCREMENT,
	username      TEXT NOT NULL UNIQUE COLLATE NOCASE,
	password_hash TEXT NOT NULL,
	is_admin      INTEGER NOT NULL DEFAULT 0,
	created_at    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS user_library (
	user_id         INTEGER NOT NULL,
	manga_id        TEXT NOT NULL,
	status          TEXT NOT NULL CHECK (status IN ('plan-to-read','reading','completed')),
	current_chapter INTEGER NOT NULL DEFAULT 0 CHECK (current_chapter >= 0),
	updated_at      TEXT NOT NULL,
	version         INTEGER NOT NULL DEFAULT 1,
	PRIMARY KEY (user_id, manga_id),
	FOREIGN KEY (user_id) REFERENCES users(id)
);`

// OpenDB opens the backend SQLite database and applies the schema.
func OpenDB(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func now() string { return time.Now().UTC().Format(time.RFC3339) }
