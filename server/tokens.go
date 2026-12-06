package main

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// DeviceToken 是一台设备专用的令牌，丢了手机只吊销那一台，不用换全家的令牌。
// 新版只存 sha256（Hash），不再保存明文；Token 字段仅用于兼容旧 tokens.json，
// 一旦 saveTokens 写入就会自动迁移掉。
type DeviceToken struct {
	Name     string `json:"name"`
	ID       string `json:"id,omitempty"`
	Token    string `json:"token,omitempty"`
	Hash     string `json:"hash,omitempty"`
	Created  int64  `json:"created"`
	Revoked  bool   `json:"revoked"`
	LastIP   string `json:"last_ip,omitempty"`
	LastSeen int64  `json:"last_seen,omitempty"`
	DeviceID string `json:"device_id,omitempty"`
}

var tokenMu sync.Mutex

func (s *Server) tokensFile() string { return filepath.Join(s.dataDir, "tokens.json") }

func tokenHash(t string) string {
	h := sha256.Sum256([]byte(t))
	return hex.EncodeToString(h[:])
}

// tokenID 是给人看的短标识，用来精确吊销某一台设备（同名令牌可以有多条）。
func tokenID(hash string) string {
	if len(hash) > 12 {
		return hash[:12]
	}
	return hash
}

// noteDeviceSeen 记录设备令牌最近一次使用时的 IP / 设备标识，供“已授权设备”列表展示。
// 同一个令牌最多每 10 分钟落一次盘，避免每个请求都写 tokens.json。
func (s *Server) noteDeviceSeen(tok, ip, deviceID, name, platform string) {
	if tok == "" || s.token == "" {
		return
	}
	if subtle.ConstantTimeCompare([]byte(tok), []byte(s.token)) == 1 {
		s.noteDevice(ip, deviceID, name, platform, "", "", true)
		return
	}
	h := tokenHash(tok)
	now := time.Now().Unix()
	tokenID, tokenName := "", ""
	tokenMu.Lock()
	for i := range s.tokens {
		if s.tokens[i].Revoked || s.tokens[i].Hash != h {
			continue
		}
		t := &s.tokens[i]
		needSave := t.LastSeen == 0 || now-t.LastSeen > 600
		t.LastIP = ip
		t.LastSeen = now
		if deviceID != "" {
			t.DeviceID = deviceID
		}
		tokenID, tokenName = t.ID, t.Name
		if needSave {
			_ = s.saveTokensLocked()
		}
		break
	}
	tokenMu.Unlock()
	s.noteDevice(ip, deviceID, name, platform, tokenID, tokenName, false)
}

func (s *Server) loadTokens() {
	tokenMu.Lock()
	defer tokenMu.Unlock()
	b, err := os.ReadFile(s.tokensFile())
	if err != nil {
		return
	}
	var list []DeviceToken
	if json.Unmarshal(b, &list) == nil {
		for i := range list {
			if list[i].ID == "" && list[i].Hash != "" {
				list[i].ID = tokenID(list[i].Hash)
			}
		}
		s.tokens = list
	}
}

func (s *Server) saveTokens() error {
	tokenMu.Lock()
	defer tokenMu.Unlock()
	return s.saveTokensLocked()
}

// authOK：主令牌或任一未吊销的设备令牌都算通过。
// 空令牌只有在显式 -no-auth 时才放行；正常启动已经因为空令牌拒绝启动了。
func (s *Server) authOK(tok string) bool {
	if s.token == "" {
		return s.noAuth
	}
	if subtle.ConstantTimeCompare([]byte(tok), []byte(s.token)) == 1 {
		return true
	}
	h := tokenHash(tok)
	tokenMu.Lock()
	defer tokenMu.Unlock()
	for _, t := range s.tokens {
		if t.Revoked {
			continue
		}
		if t.Hash != "" {
			if subtle.ConstantTimeCompare([]byte(h), []byte(t.Hash)) == 1 {
				return true
			}
			continue
		}
		// 兼容还没迁移的旧记录
		if t.Token != "" && subtle.ConstantTimeCompare([]byte(tok), []byte(t.Token)) == 1 {
			return true
		}
	}
	return false
}

func maskToken(t string) string {
	if len(t) <= 8 {
		return "****"
	}
	return t[:4] + "…" + t[len(t)-4:]
}

func maskedToken(t DeviceToken) string {
	if t.Token != "" {
		return maskToken(t.Token)
	}
	if t.Hash != "" {
		return maskToken(t.Hash)
	}
	return "****"
}

func (s *Server) handleTokens(w http.ResponseWriter, r *http.Request) {
	// 只有主令牌能管令牌（设备令牌、空令牌都不行）
	if !s.requireAdmin(w, r) {
		return
	}

	tokenMu.Lock()
	defer tokenMu.Unlock()

	switch r.Method {
	case http.MethodGet:
		out := make([]map[string]any, 0, len(s.tokens))
		for _, t := range s.tokens {
			out = append(out, map[string]any{
				"name": t.Name, "id": t.ID, "masked": maskedToken(t),
				"created": t.Created, "revoked": t.Revoked,
				"last_ip": t.LastIP, "last_seen": t.LastSeen, "device_id": t.DeviceID,
			})
		}
		sort.Slice(out, func(i, j int) bool {
			return out[i]["created"].(int64) > out[j]["created"].(int64)
		})
		writeJSON(w, 200, map[string]any{"tokens": out, "devices": s.listDevices(), "main_devices": s.listMainDevices(), "server_version": serverVersion})

	case http.MethodPost:
		var req struct {
			Name     string `json:"name"`
			Revoke   string `json:"revoke"`
			RevokeID string `json:"revoke_id"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil {
			fail(w, 400, "请求体解析失败")
			return
		}

		if req.RevokeID != "" || req.Revoke != "" {
			hit := false
			for i := range s.tokens {
				if req.RevokeID != "" {
					// 按短 ID 精确吊销一台，同名设备不会互相误伤
					if s.tokens[i].ID == req.RevokeID {
						s.tokens[i].Revoked = true
						hit = true
					}
					continue
				}
				if s.tokens[i].Name == req.Revoke {
					s.tokens[i].Revoked = true
					hit = true
				}
			}
			if !hit {
				fail(w, 404, "没有这个令牌")
				return
			}
			if err := s.saveTokensLocked(); err != nil {
				fail(w, 500, err.Error())
				return
			}
			writeJSON(w, 200, map[string]any{"ok": true, "revoked": req.Revoke, "revoked_id": req.RevokeID})
			return
		}

		if !nameRe.MatchString(req.Name) {
			fail(w, 400, "名字只能用字母数字 . _ -（1–64 字）")
			return
		}
		for _, t := range s.tokens {
			if t.Name == req.Name && !t.Revoked {
				fail(w, 409, "同名令牌已存在，先吊销再建")
				return
			}
		}

		b := make([]byte, 20)
		if _, err := rand.Read(b); err != nil {
			fail(w, 500, "生成令牌失败")
			return
		}
		tok := hex.EncodeToString(b)
		h := tokenHash(tok)
		s.tokens = append(s.tokens, DeviceToken{
			Name: req.Name, ID: tokenID(h), Hash: h, Created: time.Now().Unix(),
		})
		if err := s.saveTokensLocked(); err != nil {
			fail(w, 500, err.Error())
			return
		}
		// 明文只在这里回一次，之后服务器上只有哈希
		writeJSON(w, 200, map[string]any{"ok": true, "name": req.Name, "token": tok})

	default:
		fail(w, 405, "只支持 GET / POST")
	}
}

// saveTokensLocked 调用前已持有 tokenMu（handleTokens 持有），避免重复加锁。
func (s *Server) saveTokensLocked() error {
	for i := range s.tokens {
		if s.tokens[i].Hash == "" && s.tokens[i].Token != "" {
			s.tokens[i].Hash = tokenHash(s.tokens[i].Token)
			s.tokens[i].Token = ""
		}
		if s.tokens[i].ID == "" && s.tokens[i].Hash != "" {
			s.tokens[i].ID = tokenID(s.tokens[i].Hash)
		}
	}
	b, err := json.MarshalIndent(s.tokens, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.tokensFile() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.tokensFile())
}
