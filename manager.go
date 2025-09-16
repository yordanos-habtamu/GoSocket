package main

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
)

var (
	websocketUpgrader = websocket.Upgrader{
		ReadBufferSize: 1024,
		WriteBufferSize: 1024,
		CheckOrigin: checkOrigin,
	}
)

type Manager struct {
   client ClientList
   sync.RWMutex
   handlers map[string]EventHandler
}

func NewManager() *Manager {
	m := &Manager{
     client:make(ClientList),
	 handlers: make(map[string]EventHandler),
	}
	m.setUpEventHandlers()
	return m
}

func (m *Manager) setUpEventHandlers(){
    m.handlers[EventSendMessage] = SendMessage
}

func SendMessage(event Event , c *Client) error{
	fmt.Println(event)
	return nil
}

func (m *Manager) routeEvent(event Event, c *Client ) error {
	if handler, ok:= m.handlers[event.Type];ok{
		if err := handler(event,c); err!=nil{
			log.Println("Error handling event:",err)
			return err
		}
	}else{
		return errors.New("No handler for event type" + event.Type)
	}
	return nil
}

func (m *Manager) serverWs(w http.ResponseWriter,r *http.Request){
	log.Println("New connection")
	conn,err:=websocketUpgrader.Upgrade(w,r,nil)
	if err !=nil{
		log.Println(err)
		return 
	}
	client := NewClient(conn,m)
	m.addClient(client) 
	//client rountines to be written down heree
  go client.readMessages()
  go client.writeMessages()
}

func (m *Manager)addClient(c *Client){
	m.Lock()
	defer m.Unlock()
	m.client[c]=true
}
func (m *Manager) removeClient(c *Client){
	m.Lock()
	defer m.Unlock()
	if _,ok := m.client[c];ok{
	  c.connection.Close()
	  delete (m.client,c)
	}
}
func checkOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	switch origin {
	case "http://localhost:8000":
		return true
	default:
		return false
	}
}
