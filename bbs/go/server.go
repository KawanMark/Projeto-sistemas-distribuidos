package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	zmq4 "github.com/go-zeromq/zmq4"
	"github.com/vmihailenco/msgpack/v5"
)

var usernameRE = regexp.MustCompile(`^[a-zA-Z0-9_]{3,20}$`)
var channelRE = regexp.MustCompile(`^[a-z0-9_-]{2,30}$`)

func nowISO() string {
	return time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

type Store struct {
	channelsFile string
	loginsFile   string
}

func NewStore(dataDir string) (*Store, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, err
	}
	s := &Store{
		channelsFile: filepath.Join(dataDir, "channels.txt"),
		loginsFile:   filepath.Join(dataDir, "logins.jsonl"),
	}
	if _, err := os.Stat(s.channelsFile); os.IsNotExist(err) {
		if err := os.WriteFile(s.channelsFile, []byte("geral\n"), 0644); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) ListChannels() ([]string, error) {
	f, err := os.Open(s.channelsFile)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	set := map[string]struct{}{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if line := strings.TrimSpace(sc.Text()); line != "" {
			set[line] = struct{}{}
		}
	}
	out := make([]string, 0, len(set))
	for c := range set {
		out = append(out, c)
	}
	sort.Strings(out)
	return out, nil
}

func (s *Store) CreateChannel(channel string) (bool, error) {
	channels, err := s.ListChannels()
	if err != nil {
		return false, err
	}
	for _, c := range channels {
		if c == channel {
			return false, nil
		}
	}
	f, err := os.OpenFile(s.channelsFile, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return false, err
	}
	defer f.Close()
	_, err = fmt.Fprintln(f, channel)
	return err == nil, err
}

func (s *Store) AppendLogin(username, timestamp string) error {
	f, err := os.OpenFile(s.loginsFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	line, _ := json.Marshal(map[string]string{"username": username, "timestamp": timestamp})
	_, err = fmt.Fprintln(f, string(line))
	return err
}

func mkResponse(action, serverID, status string, extra map[string]interface{}) map[string]interface{} {
	rep := map[string]interface{}{
		"version":   1,
		"type":      "response",
		"action":    action,
		"timestamp": nowISO(),
		"server_id": serverID,
		"status":    status,
	}
	for k, v := range extra {
		rep[k] = v
	}
	return rep
}

func handle(req map[string]interface{}, store *Store, serverID string) map[string]interface{} {
	action, _ := req["action"].(string)
	switch action {
	case "login":
		username, _ := req["username"].(string)
		if !usernameRE.MatchString(username) {
			return mkResponse("login", serverID, "error", map[string]interface{}{
				"error_code": "INVALID_USERNAME", "error_message": "username must match ^[a-zA-Z0-9_]{3,20}$",
			})
		}
		_ = store.AppendLogin(username, nowISO())
		return mkResponse("login", serverID, "ok", nil)

	case "list_channels":
		channels, err := store.ListChannels()
		if err != nil {
			return mkResponse("list_channels", serverID, "error", map[string]interface{}{
				"error_code": "STORAGE_ERROR", "error_message": err.Error(),
			})
		}
		return mkResponse("list_channels", serverID, "ok", map[string]interface{}{"channels": channels})

	case "create_channel":
		channel, _ := req["channel"].(string)
		if !channelRE.MatchString(channel) {
			return mkResponse("create_channel", serverID, "error", map[string]interface{}{
				"error_code": "INVALID_CHANNEL_NAME", "error_message": "channel must match ^[a-z0-9_-]{2,30}$",
			})
		}
		created, err := store.CreateChannel(channel)
		if err != nil {
			return mkResponse("create_channel", serverID, "error", map[string]interface{}{
				"error_code": "STORAGE_ERROR", "error_message": err.Error(),
			})
		}
		if !created {
			return mkResponse("create_channel", serverID, "error", map[string]interface{}{
				"error_code": "CHANNEL_ALREADY_EXISTS", "error_message": "channel already exists",
			})
		}
		return mkResponse("create_channel", serverID, "ok", nil)

	default:
		return mkResponse(action, serverID, "error", map[string]interface{}{
			"error_code": "UNKNOWN_ACTION", "error_message": "unsupported action",
		})
	}
}

func main() {
	serverID    := envOr("SERVER_ID", "server_go_1")
	backendAddr := envOr("BROKER_BACKEND_ADDR", "tcp://broker:5556")
	dataDir     := envOr("DATA_DIR", "/app/data")

	store, err := NewStore(dataDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "store init error: %v\n", err)
		os.Exit(1)
	}

	sock := zmq4.NewRep(context.Background())
	defer sock.Close()

	if err := sock.Dial(backendAddr); err != nil {
		fmt.Fprintf(os.Stderr, "dial error: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("[SERVER:%s] connected=%s\n", serverID, backendAddr)

	for {
		msg, err := sock.Recv()
		if err != nil {
			fmt.Fprintf(os.Stderr, "[SERVER:%s] recv error: %v\n", serverID, err)
			continue
		}
		raw := msg.Frames[0]

		var req map[string]interface{}
		var rep map[string]interface{}
		if err := msgpack.Unmarshal(raw, &req); err != nil {
			rep = mkResponse("unknown", serverID, "error", map[string]interface{}{
				"error_code": "BAD_REQUEST", "error_message": err.Error(),
			})
		} else {
			fmt.Printf("[SERVER:%s] RECV %v\n", serverID, req)
			rep = handle(req, store, serverID)
		}

		fmt.Printf("[SERVER:%s] SEND %v\n", serverID, rep)
		repBytes, _ := msgpack.Marshal(rep)
		if err := sock.Send(zmq4.NewMsg(repBytes)); err != nil {
			fmt.Fprintf(os.Stderr, "[SERVER:%s] send error: %v\n", serverID, err)
		}
	}
}
