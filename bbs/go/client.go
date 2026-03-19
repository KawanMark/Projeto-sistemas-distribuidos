package main

import (
	"context"
	"fmt"
	"os"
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

func mkRequest(action, clientID string, extra map[string]interface{}) map[string]interface{} {
	req := map[string]interface{}{
		"version":   1,
		"type":      "request",
		"action":    action,
		"timestamp": nowISO(),
		"client_id": clientID,
	}
	for k, v := range extra {
		req[k] = v
	}
	return req
}

func sendRecv(sock zmq4.Socket, req map[string]interface{}, clientID string) (map[string]interface{}, error) {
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
	fmt.Printf("[CLIENT:%s] RECV %v\n", clientID, rep)
	return rep, nil
}

func main() {
	clientID := envOr("CLIENT_ID", "client_go_1")
	username  := envOr("USERNAME", "bot_go")
	addr      := envOr("REQUEST_ADDR", "tcp://broker:5555")
	channel   := envOr("CHANNEL_TO_CREATE", "go")

	time.Sleep(3 * time.Second)

	sock := zmq4.NewReq(context.Background())
	defer sock.Close()

	if err := sock.Dial(addr); err != nil {
		fmt.Fprintf(os.Stderr, "dial error: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("[CLIENT:%s] connected=%s\n", clientID, addr)

	// Login com retry
	logged := false
	for i := 1; i <= 5; i++ {
		rep, err := sendRecv(sock, mkRequest("login", clientID, map[string]interface{}{"username": username}), clientID)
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

	// Listar canais
	repList, err := sendRecv(sock, mkRequest("list_channels", clientID, nil), clientID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[CLIENT:%s] list_channels error: %v\n", clientID, err)
		return
	}

	// Verificar se canal já existe
	exists := false
	if rawChannels, ok := repList["channels"]; ok {
		if chList, ok := rawChannels.([]interface{}); ok {
			for _, c := range chList {
				if s, ok := c.(string); ok && s == channel {
					exists = true
					break
				}
			}
		}
	}

	if exists {
		fmt.Printf("[CLIENT:%s] channel '%s' already exists\n", clientID, channel)
	} else {
		sendRecv(sock, mkRequest("create_channel", clientID, map[string]interface{}{"channel": channel}), clientID)
	}

	fmt.Printf("[CLIENT:%s] done\n", clientID)
}
