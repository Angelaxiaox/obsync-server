package main

import (
	"bufio"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	_ "modernc.org/sqlite"
)

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

func parseInt64(s string) (int64, error) { return strconv.ParseInt(s, 10, 64) }

func str(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

// metaDB 是索引的持久化层：heads / versions / events 三张表 + meta。
// 正文仍然按 sha256 存在 blobs 目录，不塞进数据库。
type metaDB struct {
	db *sql.DB
}

const schemaSQL = `
CREATE TABLE IF NOT EXISTS meta (
  k TEXT PRIMARY KEY,
  v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS heads (
  path    TEXT PRIMARY KEY,
  hash    TEXT NOT NULL,
  size    INTEGER NOT NULL DEFAULT 0,
  mtime   INTEGER NOT NULL DEFAULT 0,
  rev     INTEGER NOT NULL,
  deleted INTEGER NOT NULL DEFAULT 0,
  dir     INTEGER NOT NULL DEFAULT 0,
  device  TEXT,
  updated INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_heads_rev  ON heads(rev);
CREATE INDEX IF NOT EXISTS idx_heads_hash ON heads(hash);
CREATE TABLE IF NOT EXISTS versions (
  id     INTEGER PRIMARY KEY AUTOINCREMENT,
  rev    INTEGER,
  path   TEXT,
  hash   TEXT,
  size   INTEGER,
  device TEXT,
  op     TEXT,
  prev   TEXT,
  ts     INTEGER
);
CREATE INDEX IF NOT EXISTS idx_versions_path ON versions(path, rev DESC);
CREATE INDEX IF NOT EXISTS idx_versions_ts   ON versions(ts);
CREATE TABLE IF NOT EXISTS events (
  id     INTEGER PRIMARY KEY AUTOINCREMENT,
  rev    INTEGER,
  ts     INTEGER,
  op     TEXT,
  path   TEXT,
  device TEXT,
  detail TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts);
`

func openMeta(dir string) (*metaDB, error) {
	p := filepath.Join(dir, "state.db")
	dsn := "file:" + filepath.ToSlash(p) +
		"?_pragma=journal_mode(WAL)" +
		"&_pragma=synchronous(NORMAL)" +
		"&_pragma=busy_timeout(5000)" +
		"&_pragma=foreign_keys(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// 单进程、单写者：连接数压到 1，彻底避开 SQLITE_BUSY
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schemaSQL); err != nil {
		db.Close()
		return nil, err
	}
	// 老库升级：heads 表补 dir 列。SQLite 没有 ADD COLUMN IF NOT EXISTS，重复执行报错忽略即可。
	if _, err := db.Exec(`ALTER TABLE heads ADD COLUMN dir INTEGER NOT NULL DEFAULT 0`); err != nil &&
		!strings.Contains(err.Error(), "duplicate column name") {
		log.Printf("heads 表加 dir 列失败（可忽略）: %v", err)
	}
	return &metaDB{db: db}, nil
}

func (m *metaDB) close() {
	if m != nil && m.db != nil {
		_ = m.db.Close()
	}
}

// empty 表示还没导入过任何索引
func (m *metaDB) empty() (bool, error) {
	var v string
	err := m.db.QueryRow(`SELECT v FROM meta WHERE k='rev'`).Scan(&v)
	if err == sql.ErrNoRows {
		return true, nil
	}
	return false, err
}

// importJSON 把老的 index.json / versions.jsonl 一次性搬进来
func (m *metaDB) importJSON(indexPath, versionsPath string) (int, int, error) {
	b, err := os.ReadFile(indexPath)
	if err != nil {
		return 0, 0, err
	}
	var f indexFile
	if err := json.Unmarshal(b, &f); err != nil {
		return 0, 0, err
	}

	tx, err := m.db.Begin()
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()

	stmt, err := tx.Prepare(`INSERT OR REPLACE INTO heads
		(path,hash,size,mtime,rev,deleted,dir,device,updated) VALUES (?,?,?,?,?,?,?,?,?)`)
	if err != nil {
		return 0, 0, err
	}
	for _, h := range f.Heads {
		if _, err := stmt.Exec(h.Path, h.Hash, h.Size, h.Mtime, h.Rev, boolInt(h.Deleted), boolInt(h.Dir), h.Device, h.Updated); err != nil {
			stmt.Close()
			return 0, 0, err
		}
	}
	stmt.Close()
	if _, err := tx.Exec(`INSERT OR REPLACE INTO meta(k,v) VALUES('rev',?)`, itoa(f.Rev)); err != nil {
		return 0, 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}

	// 历史版本尽力导入，失败不影响主流程
	nVer := 0
	if n, err := m.importVersions(versionsPath); err == nil {
		nVer = n
	}
	return len(f.Heads), nVer, nil
}

func (m *metaDB) importVersions(p string) (int, error) {
	f, err := os.Open(p)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	defer f.Close()

	tx, err := m.db.Begin()
	if err != nil {
		return 0, err
	}
	// 不要用 defer 捕获 tx/stmt：循环里每 5000 行会 Commit 并换成新的 tx/stmt，
	// defer 绑定的是旧变量，新事务出错时就没人回滚，会把唯一连接一直占住。
	stmt, err := tx.Prepare(`INSERT INTO versions(rev,path,hash,size,device,op,prev,ts)
		VALUES (?,?,?,?,?,?,?,?)`)
	if err != nil {
		tx.Rollback()
		return 0, err
	}

	n := 0
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		if len(sc.Bytes()) == 0 {
			continue
		}
		var v Version
		if json.Unmarshal(sc.Bytes(), &v) != nil {
			continue
		}
		if _, err := stmt.Exec(v.Rev, v.Path, v.Hash, v.Size, v.Device, v.Op, v.Prev, v.Ts); err != nil {
			stmt.Close()
			tx.Rollback()
			return n, err
		}
		n++
		if n%5000 == 0 {
			stmt.Close()
			if err := tx.Commit(); err != nil {
				return n, err
			}
			tx, err = m.db.Begin()
			if err != nil {
				return n, err
			}
			stmt, err = tx.Prepare(`INSERT INTO versions(rev,path,hash,size,device,op,prev,ts)
				VALUES (?,?,?,?,?,?,?,?)`)
			if err != nil {
				tx.Rollback()
				return n, err
			}
		}
	}
	stmt.Close()
	if err := sc.Err(); err != nil {
		tx.Rollback()
		return n, err
	}
	return n, tx.Commit()
}

// loadHeads 启动时把 heads 读进内存，Manifest/Stats 仍然走内存，快且简单
func (m *metaDB) loadHeads(v *Vault) error {
	rows, err := m.db.Query(`SELECT path,hash,size,mtime,rev,deleted,dir,device,updated FROM heads`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		h := &Head{}
		var del, dir int
		var device sql.NullString
		if err := rows.Scan(&h.Path, &h.Hash, &h.Size, &h.Mtime, &h.Rev, &del, &dir, &device, &h.Updated); err != nil {
			return err
		}
		h.Deleted = del != 0
		h.Dir = dir != 0
		h.Device = device.String
		// 老库里的 mtime 是秒，统一折算成毫秒后再交给内存
		h.Mtime = normalizeMtime(h.Mtime)
		v.heads[h.Path] = h
		if h.Rev > v.rev {
			v.rev = h.Rev
		}
	}
	var rev string
	if err := m.db.QueryRow(`SELECT v FROM meta WHERE k='rev'`).Scan(&rev); err == nil {
		if n, err := parseInt64(rev); err == nil && n > v.rev {
			v.rev = n
		}
	}
	return rows.Err()
}

// getMeta 读 meta 表的任意键；不存在或出错返回空串
func (m *metaDB) getMeta(k string) string {
	var v string
	_ = m.db.QueryRow(`SELECT v FROM meta WHERE k=?`, k).Scan(&v)
	return v
}

// setMeta 写 meta 表的任意键（epoch / min_visible_rev 等）
func (m *metaDB) setMeta(k, v string) error {
	_, err := m.db.Exec(`INSERT OR REPLACE INTO meta(k,v) VALUES(?,?)`, k, v)
	return err
}

// commit 一次事务写完：变更的 heads、删掉的 heads、版本链、事件、rev
func (m *metaDB) commit(rev int64, ups []*Head, dels []string, vers []Version, events []map[string]any) error {
	tx, err := m.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if len(ups) > 0 {
		stmt, err := tx.Prepare(`INSERT OR REPLACE INTO heads
			(path,hash,size,mtime,rev,deleted,dir,device,updated) VALUES (?,?,?,?,?,?,?,?,?)`)
		if err != nil {
			return err
		}
		for _, h := range ups {
			if _, err := stmt.Exec(h.Path, h.Hash, h.Size, h.Mtime, h.Rev, boolInt(h.Deleted), boolInt(h.Dir), h.Device, h.Updated); err != nil {
				stmt.Close()
				return err
			}
		}
		stmt.Close()
	}

	if len(dels) > 0 {
		stmt, err := tx.Prepare(`DELETE FROM heads WHERE path=?`)
		if err != nil {
			return err
		}
		for _, p := range dels {
			if _, err := stmt.Exec(p); err != nil {
				stmt.Close()
				return err
			}
		}
		stmt.Close()
	}

	if len(vers) > 0 {
		stmt, err := tx.Prepare(`INSERT INTO versions(rev,path,hash,size,device,op,prev,ts)
			VALUES (?,?,?,?,?,?,?,?)`)
		if err != nil {
			return err
		}
		for _, v := range vers {
			if _, err := stmt.Exec(v.Rev, v.Path, v.Hash, v.Size, v.Device, v.Op, v.Prev, v.Ts); err != nil {
				stmt.Close()
				return err
			}
		}
		stmt.Close()
	}

	if len(events) > 0 {
		stmt, err := tx.Prepare(`INSERT INTO events(rev,ts,op,path,device,detail)
			VALUES (?,?,?,?,?,?)`)
		if err != nil {
			return err
		}
		for _, e := range events {
			detail, _ := json.Marshal(e)
			if _, err := stmt.Exec(
				e["rev"], e["ts"], str(e["op"]), str(e["path"]), str(e["device"]), string(detail),
			); err != nil {
				stmt.Close()
				return err
			}
		}
		stmt.Close()
	}

	if _, err := tx.Exec(`INSERT OR REPLACE INTO meta(k,v) VALUES('rev',?)`, itoa(rev)); err != nil {
		return err
	}
	return tx.Commit()
}

// history 直接走索引，不再扫整个 versions.jsonl
func (m *metaDB) history(p string) ([]Version, error) {
	rows, err := m.db.Query(`SELECT rev,path,hash,size,device,op,prev,ts FROM versions
		WHERE path=? ORDER BY rev DESC`, p)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Version, 0, 16)
	for rows.Next() {
		var v Version
		if err := rows.Scan(&v.Rev, &v.Path, &v.Hash, &v.Size, &v.Device, &v.Op, &v.Prev, &v.Ts); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// hashesSince 把窗口内的历史版本哈希喂给 GC 的保留集
func (m *metaDB) hashesSince(cutoff int64, fn func(string)) error {
	rows, err := m.db.Query(`SELECT DISTINCT hash FROM versions WHERE ts>=?`, cutoff)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			return err
		}
		fn(h)
	}
	return rows.Err()
}

// hasVersion 判断某个 hash 是否真在该路径的历史版本里出现过。
// 用来挡住客户端送来的伪造/过期 base，避免拿错误的共同祖先做三方合并。
func (m *metaDB) hasVersion(p, hash string) (bool, error) {
	var one int
	err := m.db.QueryRow(`SELECT 1 FROM versions WHERE path=? AND hash=? LIMIT 1`, p, hash).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// renameHistory 把某个路径的历史整体挪到新路径，改名后版本链不断档
func (m *metaDB) renameHistory(from, to string) error {
	_, err := m.db.Exec(`UPDATE versions SET path=? WHERE path=?`, to, from)
	return err
}

// renameHistoryPrefix 处理目录改名：把 from/ 下所有子孙的历史路径一起改到 to/。
// 用 length()/substr 按字符（不是字节）截断，中文目录名才不会切坏；
// 用 substr 前缀比较避免路径里的 % / _ 被 LIKE 当成通配符。
// 注意 SQLite 的 substr 从 1 开始计数，length(from)+1 正好是 from 后面那个 "/"。
func (m *metaDB) renameHistoryPrefix(from, to string) error {
	if err := m.renameHistory(from, to); err != nil {
		return err
	}
	_, err := m.db.Exec(
		`UPDATE versions SET path = ? || substr(path, length(?)+1) WHERE substr(path, 1, length(?)+1) = ?`,
		to, from, from, from+"/",
	)
	return err
}

// pruneVersionsBefore 历史版本行也按窗口清理，避免表无限长
func (m *metaDB) pruneVersionsBefore(cutoff int64) (int64, error) {
	r, err := m.db.Exec(`DELETE FROM versions WHERE ts < ?`, cutoff)
	if err != nil {
		return 0, err
	}
	return r.RowsAffected()
}

// pruneEventsBefore 事件流同样按窗口清理；不清理的话 events 表会一直涨。
func (m *metaDB) pruneEventsBefore(cutoff int64) (int64, error) {
	r, err := m.db.Exec(`DELETE FROM events WHERE ts < ?`, cutoff)
	if err != nil {
		return 0, err
	}
	return r.RowsAffected()
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
