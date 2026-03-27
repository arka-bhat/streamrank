package websocket

import (
	"log"
	"sync"
	"time"
)

// maintains the set of active clients and broadcasts messages to them
type Hub struct {
	clients    map[string]map[*Client]bool // Registered clients per race
	broadcast  chan Message                // Inbound messages from clients
	register   chan *Client                // Register requests from clients
	unregister chan *Client                // Unregister requests from clients
	mu         sync.RWMutex                // Mutex for thread-safe access to clients map
}

// NewHub creates a new Hub
func NewHub() *Hub {
	return &Hub{
		clients:    make(map[string]map[*Client]bool),
		broadcast:  make(chan Message, 256),
		register:   make(chan *Client),
		unregister: make(chan *Client),
	}
}

// Run starts the hub's main loop.
// This runs in a single goroutine and manages all WebSocket connections.
func (h *Hub) Run() {
	for {
		select {
		case client := <-h.register:
			h.mu.Lock()
			if h.clients[client.raceID] == nil {
				h.clients[client.raceID] = make(map[*Client]bool)
			}
			h.clients[client.raceID][client] = true
			h.mu.Unlock()
			log.Printf("Client registered for race: %s, total: %d", client.raceID, len(h.clients[client.raceID]))

		case client := <-h.unregister:
			h.mu.Lock()
			if clients, ok := h.clients[client.raceID]; ok {
				if _, exists := clients[client]; exists {
					delete(clients, client)
					close(client.send)

					if len(clients) == 0 {
						delete(h.clients, client.raceID)
					}
				}
			}
			h.mu.Unlock()
			log.Printf("Client unregistered from race: %s", client.raceID)

		case message := <-h.broadcast:
			h.mu.RLock()
			clients := h.clients[message.RaceID]
			h.mu.RUnlock()

			count := 0
			for client := range clients {
				select {
				case client.send <- message:
					count++
				default:
					// Client not responding, disconnect
					close(client.send)
					h.mu.Lock()
					delete(h.clients[message.RaceID], client)
					h.mu.Unlock()
				}
			}

			log.Printf("Broadcasted %s to %d clients for race %s", message.Type, count, message.RaceID)
		}
	}
}

// returns the number of clients watching a specific race
func (h *Hub) GetClientCount(raceID string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if clients, ok := h.clients[raceID]; ok {
		return len(clients)
	}
	return 0
}

// sends a message to all clients watching a specific race
func (h *Hub) BroadcastToRace(raceID string, msgType MessageType, data any) {
	msg := Message{
		Type:      msgType,
		RaceID:    raceID,
		Data:      data,
		Timestamp: time.Now(),
	}

	select {
	case h.broadcast <- msg:
		// Sent successfully
	case <-time.After(time.Second):
		log.Printf("Broadcast channel full, message dropped for race %s", raceID)
	}
}
