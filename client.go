package main

import (
	"encoding/json"
	"log"
	"time"

	"github.com/gorilla/websocket"
)

type ClientList map[*Client]bool


type Client struct {
	connection *websocket.Conn
	manager    *Manager
	egress     chan Event
}

var (
	pongWait     = 10 * time.Second
	pingInterval = (pongWait * 9) / 10
)

func NewClient(connection *websocket.Conn, manager *Manager) *Client {
	return &Client{
		connection: connection,
		manager:    manager,
		egress:     make(chan Event),
	}
}

// safeCloseChannel closes a channel and recovers from panic if it's already closed.
func safeCloseChannel(ch chan Event) {
	defer func() {
		_ = recover()
	}()
	close(ch)
}

func (c *Client) readMessages() {
	// NOTE: do NOT call c.manager.removeClient(c) here.
	// The writer will perform final cleanup and remove the client.
	if err := c.connection.SetReadDeadline(time.Now().Add(pongWait)); err != nil {
		log.Printf("Error setting read deadline: %v", err)
		// signal writer to stop
		safeCloseChannel(c.egress)
		return
	}

	c.connection.SetReadLimit(512)
	c.connection.SetPongHandler(c.pongHandler)
      
	for {
		_, payload, err := c.connection.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Println("Error reading message:", err)
			} else {
				log.Println("ReadMessage error (normal path):", err)
			}
			// signal writer to stop by closing egress
			safeCloseChannel(c.egress)
			return
		}

		log.Printf("Received message: %s", payload)

		var request Event
		if err := json.Unmarshal(payload, &request); err != nil {
			log.Printf("Error unmarshalling message: %v", err)
			safeCloseChannel(c.egress)
			return
		}

		if err := c.manager.routeEvent(request, c); err != nil {
			log.Printf("Error routing event: %v", err)
			safeCloseChannel(c.egress)
			return
		}
	}
}

func (c *Client) writeMessages() {
	defer func() {
		// writer performs final cleanup: close connection and remove client from manager
		if err := c.connection.Close(); err != nil {
			// Close may return an error if already closed; that's fine to log
			log.Printf("Error closing connection: %v", err)
		}
		c.manager.removeClient(c)
		log.Println("writeMessages exited for client")
	}()

	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()

	for {
		select {
		case message, ok := <-c.egress:
			if !ok {
				// egress closed, send a close frame and exit
				_ = c.connection.WriteMessage(websocket.CloseMessage, nil)
				return
			}

			data, err := json.Marshal(message)
			if err != nil {
				log.Printf("Error marshalling message: %v", err)
				return
			}

			if err := c.connection.WriteMessage(websocket.TextMessage, data); err != nil {
				log.Printf("Error writing message to client: %v", err)
				return
			}

			log.Printf("Message Sent: %+v", message)

		case <-ticker.C:
			log.Println("Ping")
			if err := c.connection.WriteMessage(websocket.PingMessage, []byte{}); err != nil {
				log.Printf("Write message error: %v", err)
				return
			}
		}
	}
}

func (c *Client) pongHandler(pongMessage string) error {
	log.Print("Pong")
	return c.connection.SetReadDeadline(time.Now().Add(pongWait))
}

