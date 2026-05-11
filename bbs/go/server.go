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
	"strconv"
	"strings"
	"sync"
	"time"

	zmq4 "github.com/go-zeromq/zmq4"
	"github.com/vmihailenco/msgpack/v5"
)

var usernameRE = regexp.MustCompile(`^[a-zA-Z0-9_]{3,20}$`)
var channelRE = regexp.MustCompile(`^[a-z0-9_-]{2,30}$`)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func parseISO(value string) (time.Time, bool) {
	if value == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, value)
	if err == nil {
		return t.UTC(), true
	}
	t, err = time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}

func parseInt64(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint:
		return int64(n), true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		if n > uint64(^uint64(0)>>1) {
			return 0, false
		}
		return int64(n), true
	case float32:
		return int64(n), true
	case float64:
		return int64(n), true
	case string:
		parsed, err := strconv.ParseInt(n, 10, 64)
		if err != nil {
			return 0, false
		}
		return parsed, true
	default:
		return 0, false
	}
}

type LogicalClock struct {
	mu    sync.Mutex
	value int64
}

func (c *LogicalClock) Tick() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.value++
	return c.value
}

func (c *LogicalClock) Observe(received interface{}) int64 {
	incoming, ok := parseInt64(received)
	c.mu.Lock()
	defer c.mu.Unlock()
	if ok && incoming > c.value {
		c.value = incoming
	}
	return c.value
}

type PhysicalClock struct {
	mu     sync.Mutex
	offset time.Duration
}

func (c *PhysicalClock) NowISO() string {
	c.mu.Lock()
	offset := c.offset
	c.mu.Unlock()
	return time.Now().UTC().Add(offset).Format("2006-01-02T15:04:05.000Z")
}

func (c *PhysicalClock) Sync(referenceISO string) bool {
	refTime, ok := parseISO(referenceISO)
	if !ok {
		return false
	}
	c.mu.Lock()
	c.offset = refTime.Sub(time.Now().UTC())
	c.mu.Unlock()
	return true
}

func (c *PhysicalClock) SetOffsetSeconds(offset float64) {
	c.mu.Lock()
	c.offset = time.Duration(offset * float64(time.Second))
	c.mu.Unlock()
}

type Store struct {
	channelsFile     string
	loginsFile       string
	requestsFile     string
	responsesFile    string
	publicationsFile string
	mu               sync.Mutex
	publicationIDs   map[string]struct{}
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
		publicationIDs:   map[string]struct{}{},
	}
	if _, err := os.Stat(s.channelsFile); os.IsNotExist(err) {
		if err := os.WriteFile(s.channelsFile, []byte("geral\n"), 0644); err != nil {
			return nil, err
		}
	}
	s.loadPublicationIDs()
	return s, nil
}

func (s *Store) loadPublicationIDs() {
	f, err := os.Open(s.publicationsFile)
	if err != nil {
		return
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var publication map[string]interface{}
		if err := json.Unmarshal(sc.Bytes(), &publication); err != nil {
			continue
		}
		if id := toString(publication["message_id"]); id != "" {
			s.publicationIDs[id] = struct{}{}
		}
	}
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

func (s *Store) EnsureChannel(channel string) {
	if !channelRE.MatchString(channel) {
		return
	}
	channels, err := s.ListChannels()
	if err != nil {
		return
	}
	for _, c := range channels {
		if c == channel {
			return
		}
	}
	f, err := os.OpenFile(s.channelsFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = fmt.Fprintln(f, channel)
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

func (s *Store) AppendPublication(pub map[string]interface{}) bool {
	id := toString(pub["message_id"])
	s.mu.Lock()
	defer s.mu.Unlock()
	if id != "" {
		if _, exists := s.publicationIDs[id]; exists {
			return false
		}
	}
	appendJSONLine(s.publicationsFile, pub)
	if id != "" {
		s.publicationIDs[id] = struct{}{}
	}
	return true
}

type ReferenceClient struct {
	ctx           context.Context
	address       string
	serverID      string
	logicalClock  *LogicalClock
	physicalClock *PhysicalClock
}

func NewReferenceClient(ctx context.Context, address, serverID string, logicalClock *LogicalClock, physicalClock *PhysicalClock) *ReferenceClient {
	return &ReferenceClient{
		ctx:           ctx,
		address:       address,
		serverID:      serverID,
		logicalClock:  logicalClock,
		physicalClock: physicalClock,
	}
}

func (c *ReferenceClient) Request(action string, extra map[string]interface{}, syncClock bool) (map[string]interface{}, error) {
	req := map[string]interface{}{
		"version":       1,
		"type":          "reference_request",
		"action":        action,
		"server_name":   c.serverID,
		"timestamp":     c.physicalClock.NowISO(),
		"logical_clock": c.logicalClock.Tick(),
	}
	for k, v := range extra {
		req[k] = v
	}

	sock := zmq4.NewReq(c.ctx)
	defer sock.Close()
	if err := sock.Dial(c.address); err != nil {
		return nil, err
	}

	fmt.Printf("[SERVER:%s] REF_SEND %v\n", c.serverID, req)
	reqBytes, _ := msgpack.Marshal(req)
	if err := sock.Send(zmq4.NewMsg(reqBytes)); err != nil {
		return nil, err
	}
	repMsg, err := sock.Recv()
	if err != nil {
		return nil, err
	}

	var rep map[string]interface{}
	if err := msgpack.Unmarshal(repMsg.Frames[0], &rep); err != nil {
		return nil, err
	}

	c.logicalClock.Observe(rep["logical_clock"])
	synced := false
	if syncClock {
		synced = c.physicalClock.Sync(toString(rep["reference_time"]))
	}
	fmt.Printf("[SERVER:%s] REF_RECV %v synced=%v\n", c.serverID, rep, synced)
	return rep, nil
}

type ServerDirectory struct {
	mu      sync.Mutex
	servers []map[string]interface{}
	byName  map[string]int64
}

func (d *ServerDirectory) Update(list interface{}) {
	parsed := make([]map[string]interface{}, 0)
	byName := make(map[string]int64)
	items, ok := list.([]interface{})
	if ok {
		for _, raw := range items {
			entry, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			name := toString(entry["name"])
			rank, ok := parseInt64(entry["rank"])
			if name != "" && ok && rank > 0 {
				parsed = append(parsed, map[string]interface{}{"name": name, "rank": rank})
				byName[name] = rank
			}
		}
	}
	sort.Slice(parsed, func(i, j int) bool {
		ri, _ := parseInt64(parsed[i]["rank"])
		rj, _ := parseInt64(parsed[j]["rank"])
		return ri < rj
	})

	d.mu.Lock()
	d.servers = parsed
	d.byName = byName
	d.mu.Unlock()
}

func (d *ServerDirectory) Names() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]string, 0, len(d.servers))
	for _, entry := range d.servers {
		out = append(out, toString(entry["name"]))
	}
	return out
}

func (d *ServerDirectory) RankOf(name string) int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	if rank, ok := d.byName[name]; ok {
		return rank
	}
	return 0
}

type CoordinatorState struct {
	mu          sync.Mutex
	coordinator string
	rank        int64
}

func (s *CoordinatorState) Get() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.coordinator
}

func (s *CoordinatorState) GetRank() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rank
}

func (s *CoordinatorState) Set(name string, rank ...int64) {
	s.mu.Lock()
	s.coordinator = name
	if len(rank) > 0 && rank[0] > 0 {
		s.rank = rank[0]
	} else if name == "" {
		s.rank = 0
	}
	s.mu.Unlock()
}

type ElectionClient struct {
	ctx          context.Context
	address      string
	logicalClock *LogicalClock
	physical     *PhysicalClock
}

func (c *ElectionClient) SendElection(serverID string) (map[string]interface{}, error) {
	req := map[string]interface{}{
		"version":       1,
		"type":          "election_request",
		"action":        "election",
		"server_id":     serverID,
		"timestamp":     c.physical.NowISO(),
		"logical_clock": c.logicalClock.Tick(),
	}

	sock := zmq4.NewReq(c.ctx)
	defer sock.Close()
	if err := sock.Dial(c.address); err != nil {
		return nil, err
	}

	fmt.Printf("[SERVER:%s] ELECTION_SEND %v\n", serverID, req)
	reqBytes, _ := msgpack.Marshal(req)
	if err := sock.Send(zmq4.NewMsg(reqBytes)); err != nil {
		return nil, err
	}

	repMsg, err := sock.Recv()
	if err != nil {
		return nil, err
	}

	var rep map[string]interface{}
	if err := msgpack.Unmarshal(repMsg.Frames[0], &rep); err != nil {
		return nil, err
	}
	c.logicalClock.Observe(rep["logical_clock"])
	return rep, nil
}

type CoordinatorServer struct {
	ctx          context.Context
	bindAddr     string
	serverID     string
	logicalClock *LogicalClock
	physical     *PhysicalClock
	onElection   func()
}

func (s *CoordinatorServer) Serve() error {
	repSock := zmq4.NewRep(s.ctx)
	defer repSock.Close()
	if err := repSock.Listen(s.bindAddr); err != nil {
		return err
	}
	for {
		msg, err := repSock.Recv()
		if err != nil {
			continue
		}
		var req map[string]interface{}
		if err := msgpack.Unmarshal(msg.Frames[0], &req); err != nil {
			continue
		}
		s.logicalClock.Observe(req["logical_clock"])
		action := toString(req["action"])
		var rep map[string]interface{}
		if action == "clock_sync" {
			rep = map[string]interface{}{
				"version":        1,
				"type":           "coord_response",
				"action":         "clock_sync",
				"status":         "ok",
				"timestamp":      s.physical.NowISO(),
				"coordinator":    s.serverID,
				"reference_time": s.physical.NowISO(),
				"logical_clock":  s.logicalClock.Tick(),
			}
		} else if action == "election" {
			if s.onElection != nil {
				s.onElection()
			}
			rep = map[string]interface{}{
				"version":       1,
				"type":          "election_response",
				"action":        "election",
				"status":        "ok",
				"timestamp":     s.physical.NowISO(),
				"coordinator":   s.serverID,
				"logical_clock": s.logicalClock.Tick(),
			}
		} else {
			rep = map[string]interface{}{
				"version":       1,
				"type":          "coord_response",
				"action":        action,
				"status":        "error",
				"timestamp":     s.physical.NowISO(),
				"coordinator":   s.serverID,
				"logical_clock": s.logicalClock.Tick(),
				"error_code":    "UNKNOWN_ACTION",
				"error_message": "unsupported action",
			}
		}
		repBytes, _ := msgpack.Marshal(rep)
		_ = repSock.Send(zmq4.NewMsg(repBytes))
	}
}

type CoordinatorClient struct {
	ctx          context.Context
	address      string
	serverID     string
	logicalClock *LogicalClock
	physical     *PhysicalClock
}

func (c *CoordinatorClient) RequestClock() (bool, error) {
	req := map[string]interface{}{
		"version":       1,
		"type":          "coord_request",
		"action":        "clock_sync",
		"server_id":     c.serverID,
		"timestamp":     c.physical.NowISO(),
		"logical_clock": c.logicalClock.Tick(),
	}

	sock := zmq4.NewReq(c.ctx)
	defer sock.Close()
	if err := sock.Dial(c.address); err != nil {
		return false, err
	}

	reqBytes, _ := msgpack.Marshal(req)
	if err := sock.Send(zmq4.NewMsg(reqBytes)); err != nil {
		return false, err
	}

	repMsg, err := sock.Recv()
	if err != nil {
		return false, err
	}

	var rep map[string]interface{}
	if err := msgpack.Unmarshal(repMsg.Frames[0], &rep); err != nil {
		return false, err
	}
	c.logicalClock.Observe(rep["logical_clock"])
	return c.physical.Sync(toString(rep["reference_time"])), nil
}

func mkResponse(action, serverID, status string, logicalClock *LogicalClock, physicalClock *PhysicalClock, serverRank int64, extra map[string]interface{}) map[string]interface{} {
	rep := map[string]interface{}{
		"version":       1,
		"type":          "response",
		"action":        action,
		"timestamp":     physicalClock.NowISO(),
		"server_id":     serverID,
		"server_rank":   serverRank,
		"status":        status,
		"logical_clock": logicalClock.Tick(),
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

func publishMessage(req map[string]interface{}, store *Store, serverID string, serverRank int64, pubSock zmq4.Socket, logicalClock *LogicalClock, physicalClock *PhysicalClock) map[string]interface{} {
	channel := toString(req["channel"])
	message := toString(req["message"])

	if !channelRE.MatchString(channel) {
		return mkResponse("publish_message", serverID, "error", logicalClock, physicalClock, serverRank, map[string]interface{}{
			"error_code": "INVALID_CHANNEL_NAME", "error_message": "channel must match ^[a-z0-9_-]{2,30}$",
		})
	}

	if strings.TrimSpace(message) == "" {
		return mkResponse("publish_message", serverID, "error", logicalClock, physicalClock, serverRank, map[string]interface{}{
			"error_code": "INVALID_MESSAGE", "error_message": "message must not be empty",
		})
	}

	channels, err := store.ListChannels()
	if err != nil {
		return mkResponse("publish_message", serverID, "error", logicalClock, physicalClock, serverRank, map[string]interface{}{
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
			return mkResponse("publish_message", serverID, "error", logicalClock, physicalClock, serverRank, map[string]interface{}{
				"error_code": "STORAGE_ERROR", "error_message": err.Error(),
			})
		}
	}

	publication := map[string]interface{}{
		"version":           1,
		"type":              "publication",
		"action":            "publish_message",
		"message_id":        fmt.Sprintf("%s:%d", serverID, logicalClock.Tick()),
		"timestamp":         physicalClock.NowISO(),
		"server_id":         serverID,
		"server_rank":       serverRank,
		"client_id":         toString(req["client_id"]),
		"channel":           channel,
		"message":           message,
		"request_timestamp": toString(req["timestamp"]),
		"logical_clock":     logicalClock.Tick(),
	}

	topic := []byte(channel)
	payload, _ := msgpack.Marshal(publication)
	if err := pubSock.Send(zmq4.NewMsgFrom(topic, payload)); err != nil {
		return mkResponse("publish_message", serverID, "error", logicalClock, physicalClock, serverRank, map[string]interface{}{
			"error_code": "PUBSUB_ERROR", "error_message": err.Error(),
		})
	}
	store.AppendPublication(publication)

	return mkResponse("publish_message", serverID, "ok", logicalClock, physicalClock, serverRank, nil)
}

func handle(req map[string]interface{}, store *Store, serverID string, serverRank int64, pubSock zmq4.Socket, logicalClock *LogicalClock, physicalClock *PhysicalClock) map[string]interface{} {
	action := toString(req["action"])
	switch action {
	case "login":
		username := toString(req["username"])
		if !usernameRE.MatchString(username) {
			return mkResponse("login", serverID, "error", logicalClock, physicalClock, serverRank, map[string]interface{}{
				"error_code": "INVALID_USERNAME", "error_message": "username must match ^[a-zA-Z0-9_]{3,20}$",
			})
		}
		store.AppendLogin(username, physicalClock.NowISO())
		return mkResponse("login", serverID, "ok", logicalClock, physicalClock, serverRank, nil)

	case "list_channels":
		channels, err := store.ListChannels()
		if err != nil {
			return mkResponse("list_channels", serverID, "error", logicalClock, physicalClock, serverRank, map[string]interface{}{
				"error_code": "STORAGE_ERROR", "error_message": err.Error(),
			})
		}
		return mkResponse("list_channels", serverID, "ok", logicalClock, physicalClock, serverRank, map[string]interface{}{"channels": channels})

	case "create_channel":
		channel := toString(req["channel"])
		if !channelRE.MatchString(channel) {
			return mkResponse("create_channel", serverID, "error", logicalClock, physicalClock, serverRank, map[string]interface{}{
				"error_code": "INVALID_CHANNEL_NAME", "error_message": "channel must match ^[a-z0-9_-]{2,30}$",
			})
		}
		created, err := store.CreateChannel(channel)
		if err != nil {
			return mkResponse("create_channel", serverID, "error", logicalClock, physicalClock, serverRank, map[string]interface{}{
				"error_code": "STORAGE_ERROR", "error_message": err.Error(),
			})
		}
		if !created {
			return mkResponse("create_channel", serverID, "error", logicalClock, physicalClock, serverRank, map[string]interface{}{
				"error_code": "CHANNEL_ALREADY_EXISTS", "error_message": "channel already exists",
			})
		}
		return mkResponse("create_channel", serverID, "ok", logicalClock, physicalClock, serverRank, nil)

	case "publish_message":
		return publishMessage(req, store, serverID, serverRank, pubSock, logicalClock, physicalClock)

	default:
		return mkResponse(action, serverID, "error", logicalClock, physicalClock, serverRank, map[string]interface{}{
			"error_code": "UNKNOWN_ACTION", "error_message": "unsupported action",
		})
	}
}

func tryGetRank(refClient *ReferenceClient, serverID string) int64 {
	for attempt := 1; attempt <= 30; attempt++ {
		rep, err := refClient.Request("get_rank", map[string]interface{}{"server_name": serverID}, false)
		if err == nil {
			if status, _ := rep["status"].(string); status == "ok" {
				if rank, ok := parseInt64(rep["rank"]); ok && rank > 0 {
					fmt.Printf("[SERVER:%s] rank=%d\n", serverID, rank)
					return rank
				}
			}
		}
		fmt.Printf("[SERVER:%s] get_rank retry=%d\n", serverID, attempt)
		time.Sleep(1 * time.Second)
	}
	return 0
}

func sendHeartbeat(refClient *ReferenceClient, serverID string, currentRank int64) int64 {
	rep, err := refClient.Request("heartbeat", map[string]interface{}{
		"server_name": serverID,
		"server_rank": currentRank,
	}, false)
	if err != nil {
		fmt.Printf("[SERVER:%s] heartbeat error=%v\n", serverID, err)
		return currentRank
	}
	if status, _ := rep["status"].(string); status != "ok" {
		fmt.Printf("[SERVER:%s] heartbeat failed rep=%v\n", serverID, rep)
		return currentRank
	}
	if rank, ok := parseInt64(rep["rank"]); ok && rank > 0 {
		fmt.Printf("[SERVER:%s] heartbeat ok rank=%d\n", serverID, rank)
		return rank
	}
	return currentRank
}

func main() {
	serverID := envOr("SERVER_ID", "server_go_1")
	backendAddr := envOr("BROKER_BACKEND_ADDR", "tcp://broker:5556")
	pubAddr := envOr("PUB_ADDR", "tcp://pubsub_proxy:5557")
	subAddr := envOr("SUB_ADDR", "tcp://pubsub_proxy:5558")
	referenceAddr := envOr("REFERENCE_ADDR", "tcp://reference:5560")
	dataDir := envOr("DATA_DIR", "/app/data")
	heartbeatEvery := int64(10)
	if parsed, err := strconv.ParseInt(envOr("HEARTBEAT_EVERY_MESSAGES", "10"), 10, 64); err == nil && parsed > 0 {
		heartbeatEvery = parsed
	}
	clockSyncEvery := int64(15)
	coordBasePort := int64(7000)

	store, err := NewStore(dataDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "store init error: %v\n", err)
		os.Exit(1)
	}

	logicalClock := &LogicalClock{}
	physicalClock := &PhysicalClock{}

	ctx := context.Background()
	reqRepSock := zmq4.NewRep(ctx)
	defer reqRepSock.Close()

	if err := reqRepSock.Dial(backendAddr); err != nil {
		fmt.Fprintf(os.Stderr, "dial error: %v\n", err)
		os.Exit(1)
	}

	pubSock := zmq4.NewPub(ctx)
	defer pubSock.Close()
	if err := pubSock.Dial(pubAddr); err != nil {
		fmt.Fprintf(os.Stderr, "pub dial error: %v\n", err)
		os.Exit(1)
	}

	subSock := zmq4.NewSub(ctx)
	defer subSock.Close()
	if err := subSock.Dial(subAddr); err != nil {
		fmt.Fprintf(os.Stderr, "sub dial error: %v\n", err)
		os.Exit(1)
	}
	if err := subSock.SetOption(zmq4.OptionSubscribe, ""); err != nil {
		fmt.Fprintf(os.Stderr, "sub subscribe error: %v\n", err)
	}

	refClient := NewReferenceClient(ctx, referenceAddr, serverID, logicalClock, physicalClock)

	fmt.Printf("[SERVER:%s] connected=%s\n", serverID, backendAddr)
	fmt.Printf("[SERVER:%s] pub_connected=%s\n", serverID, pubAddr)
	fmt.Printf("[SERVER:%s] ref_connected=%s\n", serverID, referenceAddr)
	fmt.Printf("[SERVER:%s] sub_connected=%s\n", serverID, subAddr)

	serverRank := tryGetRank(refClient, serverID)
	if serverRank <= 0 {
		fmt.Fprintf(os.Stderr, "[SERVER:%s] failed to get rank\n", serverID)
		os.Exit(1)
	}

	directory := &ServerDirectory{}
	coordinatorState := &CoordinatorState{}
	coordinatorState.Set("")

	if rep, err := refClient.Request("list_servers", nil, false); err == nil {
		if status, _ := rep["status"].(string); status == "ok" {
			directory.Update(rep["servers"])
			fmt.Printf("[SERVER:%s] available_servers=%v\n", serverID, rep["servers"])
		}
	}

	go func() {
		for {
			msg, err := subSock.Recv()
			if err != nil {
				time.Sleep(200 * time.Millisecond)
				continue
			}
			if len(msg.Frames) < 2 {
				continue
			}
			var payload map[string]interface{}
			if err := msgpack.Unmarshal(msg.Frames[1], &payload); err != nil {
				continue
			}
			logicalClock.Observe(payload["logical_clock"])
			topic := string(msg.Frames[0])
			if topic == "servers" {
				name := toString(payload["coordinator"])
				if name != "" {
					current := coordinatorState.Get()
					currentRank := coordinatorState.GetRank()
					if currentRank == 0 {
						currentRank = directory.RankOf(current)
					}
					newRank, _ := parseInt64(payload["coordinator_rank"])
					if newRank == 0 {
						newRank = directory.RankOf(name)
					}
					if current != "" && currentRank != 0 && newRank != 0 && newRank < currentRank {
						continue
					}
					coordinatorState.Set(name, newRank)
					fmt.Printf("[SERVER:%s] COORD_SUB %s\n", serverID, name)
				}
				continue
			}
			if toString(payload["action"]) == "publish_message" {
				store.EnsureChannel(toString(payload["channel"]))
				if store.AppendPublication(payload) {
					fmt.Printf("[SERVER:%s] REPL_RECV topic=%s publication=%v\n", serverID, topic, payload)
				}
			}
		}
	}()

	coordRank := serverRank
	coordAddr := fmt.Sprintf("tcp://*:%d", coordBasePort+coordRank)
	coordServer := &CoordinatorServer{ctx: ctx, bindAddr: coordAddr, serverID: serverID, logicalClock: logicalClock, physical: physicalClock}
	runElection := func() bool {
		previousCoordinator := coordinatorState.Get()
		if rep, err := refClient.Request("list_servers", nil, false); err == nil {
			if status, _ := rep["status"].(string); status == "ok" {
				directory.Update(rep["servers"])
			}
		}

		ownRank := directory.RankOf(serverID)
		if ownRank == 0 {
			ownRank = serverRank
		}
		higher := make([]string, 0)
		for _, name := range directory.Names() {
			if directory.RankOf(name) > ownRank {
				higher = append(higher, name)
			}
		}
		okReceived := false
		for _, target := range higher {
			trank := directory.RankOf(target)
			if trank == 0 {
				continue
			}
			addr := fmt.Sprintf("tcp://%s:%d", target, coordBasePort+trank)
			rep, err := (&ElectionClient{ctx: ctx, address: addr, logicalClock: logicalClock, physical: physicalClock}).SendElection(serverID)
			if err == nil && rep["status"] == "ok" {
				okReceived = true
			}
		}
		if !okReceived {
			knownCoordinator := coordinatorState.Get()
			knownRank := directory.RankOf(knownCoordinator)
			if knownCoordinator != "" && knownCoordinator != previousCoordinator && knownRank > ownRank {
				return false
			}
			coordinatorState.Set(serverID, ownRank)
			payload, _ := msgpack.Marshal(map[string]interface{}{
				"coordinator":      serverID,
				"coordinator_rank": ownRank,
				"timestamp":        physicalClock.NowISO(),
				"logical_clock":    logicalClock.Tick(),
			})
			_ = pubSock.Send(zmq4.NewMsgFrom([]byte("servers"), payload))
			return true
		}
		knownCoordinator := coordinatorState.Get()
		if knownCoordinator != "" && knownCoordinator != previousCoordinator {
			knownRank := coordinatorState.GetRank()
			if knownRank == 0 {
				knownRank = directory.RankOf(knownCoordinator)
			}
			coordinatorState.Set(knownCoordinator, knownRank)
			return false
		}
		bestName := ""
		bestRank := int64(-1)
		for _, name := range directory.Names() {
			rank := directory.RankOf(name)
			if rank > bestRank {
				bestRank = rank
				bestName = name
			}
		}
		coordinatorState.Set(bestName, bestRank)
		return false
	}

	electionMu := &sync.Mutex{}
	triggerElection := func() {
		if !electionMu.TryLock() {
			return
		}
		defer electionMu.Unlock()
		_ = runElection()
	}

	coordServer.onElection = triggerElection

	go func() {
		if err := coordServer.Serve(); err != nil {
			fmt.Fprintf(os.Stderr, "coord server error: %v\n", err)
		}
	}()

	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			serverRank = sendHeartbeat(refClient, serverID, serverRank)
			if rep, err := refClient.Request("list_servers", nil, false); err == nil {
				if status, _ := rep["status"].(string); status == "ok" {
					directory.Update(rep["servers"])
				}
			}
		}
	}()

	triggerElection()

	receivedMessages := int64(0)

	for {
		msg, err := reqRepSock.Recv()
		if err != nil {
			fmt.Fprintf(os.Stderr, "[SERVER:%s] recv error: %v\n", serverID, err)
			continue
		}
		receivedMessages++

		raw := msg.Frames[0]

		var req map[string]interface{}
		var rep map[string]interface{}
		if err := msgpack.Unmarshal(raw, &req); err != nil {
			rep = mkResponse("unknown", serverID, "error", logicalClock, physicalClock, serverRank, map[string]interface{}{
				"error_code": "BAD_REQUEST", "error_message": err.Error(),
			})
		} else {
			logicalClock.Observe(req["logical_clock"])
			store.AppendRequest(req, physicalClock.NowISO())
			fmt.Printf("[SERVER:%s] RECV %v\n", serverID, req)
			rep = handle(req, store, serverID, serverRank, pubSock, logicalClock, physicalClock)
		}

		if receivedMessages%heartbeatEvery == 0 {
			serverRank = sendHeartbeat(refClient, serverID, serverRank)
		}

		if receivedMessages%clockSyncEvery == 0 {
			if rep, err := refClient.Request("list_servers", nil, false); err == nil {
				if status, _ := rep["status"].(string); status == "ok" {
					directory.Update(rep["servers"])
				}
			}
			currentCoord := coordinatorState.Get()
			if currentCoord == "" {
				currentCoord = serverID
			}
			rank := directory.RankOf(currentCoord)
			if rank == 0 {
				rank = serverRank
			}
			coordAddr := fmt.Sprintf("tcp://%s:%d", currentCoord, coordBasePort+rank)
			coordClient := &CoordinatorClient{ctx: ctx, address: coordAddr, serverID: serverID, logicalClock: logicalClock, physical: physicalClock}
			if ok, err := coordClient.RequestClock(); err != nil || !ok {
				coordinatorState.Set("")
				triggerElection()
			}
		}

		store.AppendResponse(rep, physicalClock.NowISO())
		fmt.Printf("[SERVER:%s] SEND %v\n", serverID, rep)
		repBytes, _ := msgpack.Marshal(rep)
		if err := reqRepSock.Send(zmq4.NewMsg(repBytes)); err != nil {
			fmt.Fprintf(os.Stderr, "[SERVER:%s] send error: %v\n", serverID, err)
		}
	}
}
