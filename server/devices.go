package main

import (
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// SeenDevice 是一台真实设备（按插件生成的 device_id 去重）。
// 同一台设备换过几次令牌，这里仍然只有一条；旧令牌会在“未使用的令牌”里列出。
type SeenDevice struct {
	DeviceID  string `json:"device_id"`
	Name      string `json:"name"`
	IP        string `json:"ip"`
	Platform  string `json:"platform,omitempty"`
	LastSeen  int64  `json:"last_seen"`
	TokenID   string `json:"token_id,omitempty"`
	TokenName string `json:"token_name,omitempty"`
	Main      bool   `json:"main,omitempty"`
}

func (s *Server) devicesFile() string { return filepath.Join(s.dataDir, "devices.json") }

func deviceKey(d SeenDevice) string {
	if d.DeviceID != "" {
		return d.DeviceID
	}
	key := d.IP + "|" + d.Platform + "|" + d.Name
	if key == "||" {
		key = d.TokenID
	}
	return key
}

func (s *Server) loadMainDevices() {
	b, err := os.ReadFile(s.devicesFile())
	if err != nil {
		return
	}
	var list []SeenDevice
	if json.Unmarshal(b, &list) != nil {
		return
	}
	s.mainDevMu.Lock()
	defer s.mainDevMu.Unlock()
	if s.mainDevices == nil {
		s.mainDevices = map[string]*SeenDevice{}
	}
	for i := range list {
		d := list[i]
		if d.DeviceID == "" && d.Name == "" {
			continue
		}
		s.mainDevices[deviceKey(d)] = &d
	}
}

func (s *Server) saveDevicesLocked() {
	list := make([]SeenDevice, 0, len(s.mainDevices))
	for _, d := range s.mainDevices {
		list = append(list, *d)
	}
	b, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return
	}
	tmp := s.devicesFile() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		log.Printf("保存 devices.json 失败: %v", err)
		return
	}
	_ = os.Rename(tmp, s.devicesFile())
}

// noteDevice 记录一台设备。device_id 相同的请求只更新那一条；
// 同一台设备换了令牌，设备记录会指向最新令牌，旧令牌留给“未使用令牌”清理。
func (s *Server) noteDevice(ip, deviceID, name, platform, tokenID, tokenName string, main bool) {
	deviceID = strings.TrimSpace(deviceID)
	if len(deviceID) > 64 {
		deviceID = deviceID[:64]
	}
	name = strings.TrimSpace(name)
	if len(name) > 64 {
		name = name[:64]
	}
	platform = strings.TrimSpace(platform)
	if len(platform) > 32 {
		platform = platform[:32]
	}
	if deviceID == "" && name == "" && tokenName == "" {
		return
	}
	now := time.Now().Unix()
	d := SeenDevice{
		DeviceID: deviceID, Name: name, IP: ip, Platform: platform,
		LastSeen: now, TokenID: tokenID, TokenName: tokenName, Main: main,
	}
	key := deviceKey(d)

	s.mainDevMu.Lock()
	defer s.mainDevMu.Unlock()
	if s.mainDevices == nil {
		s.mainDevices = map[string]*SeenDevice{}
	}
	cur := s.mainDevices[key]
	if cur == nil {
		if len(s.mainDevices) >= 200 {
			oldestKey, oldest := "", int64(1<<62-1)
			for k, v := range s.mainDevices {
				if v.LastSeen < oldest {
					oldest, oldestKey = v.LastSeen, k
				}
			}
			delete(s.mainDevices, oldestKey)
		}
		s.mainDevices[key] = &d
	} else {
		needSave := cur.LastSeen == 0 || now-cur.LastSeen > 600
		cur.IP = ip
		cur.LastSeen = now
		if deviceID != "" {
			cur.DeviceID = deviceID
		}
		if name != "" {
			cur.Name = name
		}
		if platform != "" {
			cur.Platform = platform
		}
		cur.TokenID = tokenID
		cur.TokenName = tokenName
		cur.Main = main
		if needSave {
			s.saveDevicesLocked()
		}
		return
	}
	s.saveDevicesLocked()
}

func (s *Server) deviceList() []*SeenDevice {
	s.mainDevMu.Lock()
	defer s.mainDevMu.Unlock()
	list := make([]*SeenDevice, 0, len(s.mainDevices))
	for _, d := range s.mainDevices {
		if d.DeviceID == "" && d.Name == "" {
			continue
		}
		list = append(list, d)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].LastSeen > list[j].LastSeen })
	if len(list) > 100 {
		list = list[:100]
	}
	return list
}

// listDevices 给插件用：一台设备一行，带当前令牌信息。
func (s *Server) listDevices() []map[string]any {
	list := s.deviceList()
	out := make([]map[string]any, 0, len(list))
	for _, d := range list {
		out = append(out, map[string]any{
			"device_id":  d.DeviceID,
			"name":       d.Name,
			"ip":         d.IP,
			"platform":   d.Platform,
			"last_seen":  d.LastSeen,
			"token_id":   d.TokenID,
			"token_name": d.TokenName,
			"main":       d.Main,
		})
	}
	return out
}

// listMainDevices 兼容旧插件：只返回主令牌设备。
func (s *Server) listMainDevices() []map[string]any {
	list := s.deviceList()
	out := make([]map[string]any, 0, len(list))
	for _, d := range list {
		if !d.Main {
			continue
		}
		out = append(out, map[string]any{
			"device_id": d.DeviceID,
			"name":      d.Name,
			"ip":        d.IP,
			"platform":  d.Platform,
			"last_seen": d.LastSeen,
		})
	}
	return out
}
