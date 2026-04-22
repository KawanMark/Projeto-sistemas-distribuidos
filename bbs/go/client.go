package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"time"

	zmq4 "github.com/go-zeromq/zmq4"
	"github.com/vmihailenco/msgpack/v5"
)

func nowISO() string {
	return time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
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

func (c *LogicalClock) Observe(received interface{}) int64 {
	incoming, ok := parseInt64(received)
	c.mu.Lock()
	defer c.mu.Unlock()
	if ok && incoming > c.value {
		c.value = incoming
	}
	return c.value
}

func mkRequest(action, clientID string, clock *LogicalClock, extra map[string]interface{}) map[string]interface{} {
	req := map[string]interface{}{
		"version":       1,
		"type":          "request",
		"action":        action,
		"timestamp":     nowISO(),
		"client_id":     clientID,
		"logical_clock": clock.Tick(),
	}
	for k, v := range extra {
		req[k] = v
	}
	return req
}

func sendRecv(sock zmq4.Socket, req map[string]interface{}, clientID string, clock *LogicalClock) (map[string]interface{}, error) {
	fmt.Printf("[CLIENT:%s] SEND %v\n", clientID, req)
	b, err := msgpack.Marshal(req)
	if err != nil {
		return nil, err
	}
	if err := sock.Send(zmq4.NewMsg(b)); err != nil {
		return nil, err
	}
	msg, err := sock.Recv()
	if err != nil {
		return nil, err
	}
	var rep map[string]interface{}
	if err := msgpack.Unmarshal(msg.Frames[0], &rep); err != nil {
		return nil, err
	}
	clock.Observe(rep["logical_clock"])
	fmt.Printf("[CLIENT:%s] RECV %v\n", clientID, rep)
	return rep, nil
}

func channelsFromResponse(rep map[string]interface{}) []string {
	channels := make([]string, 0)
	raw, ok := rep["channels"]
	if !ok {
		return channels
	}
	list, ok := raw.([]interface{})
	if !ok {
		return channels
	}
	for _, v := range list {
		if s, ok := v.(string); ok {
			channels = append(channels, s)
		}
	}
	return channels
}

func contains(list []string, target string) bool {
	for _, v := range list {
		if v == target {
			return true
		}
	}
	return false
}

func randomChannel(clientID string) string {
	return fmt.Sprintf("ch_%s_%d", clientID, rand.Intn(900)+100)
}

func randomMessage() string {
	samples := []string{
		"bom dia time",
		"deploy concluido",
		"alguem revisa PR",
		"testes passaram",
		"monitoramento estavel",
		"nova issue aberta",
	}
	return fmt.Sprintf("%s #%d", samples[rand.Intn(len(samples))], rand.Intn(9000)+1000)
}

func subscriberLoop(subSock zmq4.Socket, clientID string, mu *sync.Mutex, subscriptions *[]string, clock *LogicalClock) {
	for {
		msg, err := subSock.Recv()
		if err != nil {
			fmt.Printf("[CLIENT:%s] sub recv error=%v\n", clientID, err)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if len(msg.Frames) < 2 {
			continue
		}
		topic := string(msg.Frames[0])

		mu.Lock()
		allowed := contains(*subscriptions, topic)
		mu.Unlock()
		if !allowed {
			continue
		}

		var payload map[string]interface{}
		if err := msgpack.Unmarshal(msg.Frames[1], &payload); err != nil {
			fmt.Printf("[CLIENT:%s] sub decode error=%v\n", clientID, err)
			continue
		}

		sentAt, _ := payload["timestamp"].(string)
		message, _ := payload["message"].(string)
		localClock := clock.Observe(payload["logical_clock"])
		receivedAt := nowISO()
		fmt.Printf("[CLIENT:%s] PUB_RECV channel=%s message=%s sent_at=%s received_at=%s logical_clock=%v local_clock=%d\n", clientID, topic, message, sentAt, receivedAt, payload["logical_clock"], localClock)
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())

	clientID := envOr("CLIENT_ID", "client_go_1")
	username := envOr("USERNAME", "bot_go")
	reqAddr := envOr("REQUEST_ADDR", "tcp://broker:5555")
	subAddr := envOr("SUB_ADDR", "tcp://pubsub_proxy:5558")

	time.Sleep(3 * time.Second)

	reqSock := zmq4.NewReq(context.Background())
	defer reqSock.Close()
	if err := reqSock.Dial(reqAddr); err != nil {
		fmt.Fprintf(os.Stderr, "req dial error: %v\n", err)
		os.Exit(1)
	}

	subSock := zmq4.NewSub(context.Background())
	defer subSock.Close()
	if err := subSock.Dial(subAddr); err != nil {
		fmt.Fprintf(os.Stderr, "sub dial error: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("[CLIENT:%s] connected_req=%s\n", clientID, reqAddr)
	fmt.Printf("[CLIENT:%s] connected_sub=%s\n", clientID, subAddr)

	logicalClock := &LogicalClock{}

	logged := false
	for i := 1; i <= 5; i++ {
		rep, err := sendRecv(reqSock, mkRequest("login", clientID, logicalClock, map[string]interface{}{"username": username}), clientID, logicalClock)
		if err == nil {
			if status, _ := rep["status"].(string); status == "ok" {
				logged = true
				break
			}
		}
		fmt.Printf("[CLIENT:%s] login retry=%d\n", clientID, i)
		time.Sleep(500 * time.Millisecond)
	}
	if !logged {
		fmt.Printf("[CLIENT:%s] login failed after 5 attempts\n", clientID)
		return
	}

	mu := &sync.Mutex{}
	subscriptions := make([]string, 0)
	go subscriberLoop(subSock, clientID, mu, &subscriptions, logicalClock)

	repList, err := sendRecv(reqSock, mkRequest("list_channels", clientID, logicalClock, nil), clientID, logicalClock)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[CLIENT:%s] list_channels error: %v\n", clientID, err)
		return
	}
	channels := channelsFromResponse(repList)

	if len(channels) < 5 {
		createdChannel := randomChannel(clientID)
		repCreate, err := sendRecv(reqSock, mkRequest("create_channel", clientID, logicalClock, map[string]interface{}{"channel": createdChannel}), clientID, logicalClock)
		if err == nil {
			if status, _ := repCreate["status"].(string); status == "ok" {
				channels = append(channels, createdChannel)
			}
		}
	}

	for {
		mu.Lock()
		currSubsCount := len(subscriptions)
		mu.Unlock()
		if currSubsCount >= 3 {
			break
		}

		repList, err = sendRecv(reqSock, mkRequest("list_channels", clientID, logicalClock, nil), clientID, logicalClock)
		if err == nil {
			channels = channelsFromResponse(repList)
		}
		if len(channels) == 0 {
			break
		}

		candidates := make([]string, 0)
		mu.Lock()
		for _, c := range channels {
			if !contains(subscriptions, c) {
				candidates = append(candidates, c)
			}
		}
		mu.Unlock()

		if len(candidates) == 0 {
			break
		}

		channel := candidates[rand.Intn(len(candidates))]
		if err := subSock.SetOption(zmq4.OptionSubscribe, channel); err != nil {
			fmt.Printf("[CLIENT:%s] subscribe error channel=%s err=%v\n", clientID, channel, err)
			continue
		}

		mu.Lock()
		subscriptions = append(subscriptions, channel)
		mu.Unlock()

		fmt.Printf("[CLIENT:%s] SUBSCRIBE channel=%s\n", clientID, channel)
		time.Sleep(200 * time.Millisecond)
	}

	for {
		repList, err = sendRecv(reqSock, mkRequest("list_channels", clientID, logicalClock, nil), clientID, logicalClock)
		if err == nil {
			channels = channelsFromResponse(repList)
		}
		if len(channels) == 0 {
			time.Sleep(1 * time.Second)
			continue
		}

		channel := channels[rand.Intn(len(channels))]
		for i := 0; i < 10; i++ {
			message := randomMessage()
			_, _ = sendRecv(reqSock, mkRequest("publish_message", clientID, logicalClock, map[string]interface{}{
				"channel": channel,
				"message": message,
			}), clientID, logicalClock)
			time.Sleep(1 * time.Second)
		}
	}
}
