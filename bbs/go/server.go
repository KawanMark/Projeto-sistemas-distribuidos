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
	channelsFile     string
	loginsFile       string
	requestsFile     string
	responsesFile    string
	publicationsFile string
}

func NewStore(dataDir string) (*Store, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, err
	}
	s := &Store{
		channelsFile:     filepath.Join(dataDir, "channels.txt"),
		loginsFile:       filepath.Join(dataDir, "logins.jsonl"),
		requestsFile:     filepath.Join(dataDir, "requests.jsonl"),
		responsesFile:    filepath.Join(dataDir, "responses.jsonl"),
		publicationsFile: filepath.Join(dataDir, "publications.jsonl"),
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

func appendJSONLine(path string, data interface{}) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return
	}
	defer f.Close()
	b, err := json.Marshal(data)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintln(f, string(b))
}

func (s *Store) AppendLogin(username, timestamp string) {
	appendJSONLine(s.loginsFile, map[string]string{"username": username, "timestamp": timestamp})
}

func (s *Store) AppendRequest(req map[string]interface{}, receivedAt string) {
	appendJSONLine(s.requestsFile, map[string]interface{}{"received_at": receivedAt, "request": req})
}

func (s *Store) AppendResponse(rep map[string]interface{}, sentAt string) {
	appendJSONLine(s.responsesFile, map[string]interface{}{"sent_at": sentAt, "response": rep})
}

func (s *Store) AppendPublication(pub map[string]interface{}) {
	appendJSONLine(s.publicationsFile, pub)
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

func toString(v interface{}) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func publishMessage(req map[string]interface{}, store *Store, serverID string, pubSock zmq4.Socket) map[string]interface{} {
	channel := toString(req["channel"])
	message := toString(req["message"])

	if !channelRE.MatchString(channel) {
		return mkResponse("publish_message", serverID, "error", map[string]interface{}{
			"error_code": "INVALID_CHANNEL_NAME", "error_message": "channel must match ^[a-z0-9_-]{2,30}$",
		})
	}

	if strings.TrimSpace(message) == "" {
		return mkResponse("publish_message", serverID, "error", map[string]interface{}{
			"error_code": "INVALID_MESSAGE", "error_message": "message must not be empty",
		})
	}

	channels, err := store.ListChannels()
	if err != nil {
		return mkResponse("publish_message", serverID, "error", map[string]interface{}{
			"error_code": "STORAGE_ERROR", "error_message": err.Error(),
		})
	}

	exists := false
	for _, c := range channels {
		if c == channel {
			exists = true
			break
		}
	}
	if !exists {
		_, err := store.CreateChannel(channel)
		if err != nil {
			return mkResponse("publish_message", serverID, "error", map[string]interface{}{
				"error_code": "STORAGE_ERROR", "error_message": err.Error(),
			})
		}
	}

	publication := map[string]interface{}{
		"version":           1,
		"type":              "publication",
		"action":            "publish_message",
		"timestamp":         nowISO(),
		"server_id":         serverID,
		"client_id":         toString(req["client_id"]),
		"channel":           channel,
		"message":           message,
		"request_timestamp": toString(req["timestamp"]),
	}

	topic := []byte(channel)
	payload, _ := msgpack.Marshal(publication)
	if err := pubSock.Send(zmq4.NewMsgFrom(topic, payload)); err != nil {
		return mkResponse("publish_message", serverID, "error", map[string]interface{}{
			"error_code": "PUBSUB_ERROR", "error_message": err.Error(),
		})
	}
	store.AppendPublication(publication)

	return mkResponse("publish_message", serverID, "ok", nil)
}

func handle(req map[string]interface{}, store *Store, serverID string, pubSock zmq4.Socket) map[string]interface{} {
	action := toString(req["action"])
	switch action {
	case "login":
		username := toString(req["username"])
		if !usernameRE.MatchString(username) {
			return mkResponse("login", serverID, "error", map[string]interface{}{
				"error_code": "INVALID_USERNAME", "error_message": "username must match ^[a-zA-Z0-9_]{3,20}$",
			})
		}
		store.AppendLogin(username, nowISO())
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
		channel := toString(req["channel"])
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

	case "publish_message":
		return publishMessage(req, store, serverID, pubSock)

	default:
		return mkResponse(action, serverID, "error", map[string]interface{}{
			"error_code": "UNKNOWN_ACTION", "error_message": "unsupported action",
		})
	}
}

func main() {
	serverID := envOr("SERVER_ID", "server_go_1")
	backendAddr := envOr("BROKER_BACKEND_ADDR", "tcp://broker:5556")
	pubAddr := envOr("PUB_ADDR", "tcp://pubsub_proxy:5557")
	dataDir := envOr("DATA_DIR", "/app/data")

	store, err := NewStore(dataDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "store init error: %v\n", err)
		os.Exit(1)
	}

	reqRepSock := zmq4.NewRep(context.Background())
	defer reqRepSock.Close()

	if err := reqRepSock.Dial(backendAddr); err != nil {
		fmt.Fprintf(os.Stderr, "dial error: %v\n", err)
		os.Exit(1)
	}

	pubSock := zmq4.NewPub(context.Background())
	defer pubSock.Close()
	if err := pubSock.Dial(pubAddr); err != nil {
		fmt.Fprintf(os.Stderr, "pub dial error: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("[SERVER:%s] connected=%s\n", serverID, backendAddr)
	fmt.Printf("[SERVER:%s] pub_connected=%s\n", serverID, pubAddr)

	for {
		msg, err := reqRepSock.Recv()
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
			store.AppendRequest(req, nowISO())
			fmt.Printf("[SERVER:%s] RECV %v\n", serverID, req)
			rep = handle(req, store, serverID, pubSock)
		}

		store.AppendResponse(rep, nowISO())
		fmt.Printf("[SERVER:%s] SEND %v\n", serverID, rep)
		repBytes, _ := msgpack.Marshal(rep)
		if err := reqRepSock.Send(zmq4.NewMsg(repBytes)); err != nil {
			fmt.Fprintf(os.Stderr, "[SERVER:%s] send error: %v\n", serverID, err)
		}
	}
}
