package main

import (
    "time"
    "log"
    "fmt"
    "context"
    "net/http"
    "sync"
    "slices"
    "database/sql"
    _ "github.com/mattn/go-sqlite3"
    "github.com/coder/websocket"
    "github.com/coder/websocket/wsjson"
)

// Type could only be history, error or message. should be enums, but go is go, i guess
type ClientMessage struct {
    Typ      string `json:"type"`
    Username string `json:"username,omitempty"`
    Roomname string `json:"room,omitempty"`
    Content  string `json:"content,omitempty"`
}

type ServerMessage struct {
    Typ       string    `json:"type"`
    Username  string    `json:"username,omitempty"`
    Content   string    `json:"content,omitempty"`
    Timestamp string    `json:"timestamp,omitempty"`
    Messages  []Message `json:"messages,omitempty"`
}

type Message struct {
    Id        int    `json:"id"`
    Roomname  string `json:"room"`
    Username  string `json:"username"`
    Content   string `json:"content"`
    Timestamp string `json:"timestamp"`
}

type Client struct {
    Conn     *websocket.Conn
    Username string
    Roomname string
    Send     chan ServerMessage // for sending messages to the client
}

func (c *Client) writeProc(ctx context.Context) {
    defer c.Conn.Close(websocket.StatusNormalClosure, "")
    for {
        select {
        case msg, ok := <-c.Send:
            if !ok {
                return
            }
            err := wsjson.Write(ctx, c.Conn, msg)
            if err != nil {
                log.Printf("write error: %v", err)
                return
            }
        case <-ctx.Done():
            return
        }
    }
}

type Room struct {
    clients map[*Client]bool
    mutex   sync.Mutex
}

type Hub struct {
    rooms  map[string]*Room
    mutex  sync.Mutex
    notifs bool
}

func (h *Hub) addClient(client *Client) {
    h.mutex.Lock()
    room, ok := h.rooms[client.Roomname]
    if !ok {
        room = &Room{
            clients: make(map[*Client]bool),
        }
        h.rooms[client.Roomname] = room
    }
    h.mutex.Unlock()

    // i hate concurrency
    room.mutex.Lock()
    room.clients[client] = true
    room.mutex.Unlock()

    if (hub.notifs) {
        log.Printf("client `%v` from room `%v` has connected", client.Username, client.Roomname)
        hub.broadcast(client.Roomname,
            ServerMessage{
                Typ: "message",
                Content: fmt.Sprintf("[user %v has joined]", client.Username),
                Username: "admin",
                Timestamp: time.Now().Format(time.RFC850),
            },
            )
    }
}

func (h *Hub) removeClient(client *Client) {
    h.mutex.Lock()
    room, ok := h.rooms[client.Roomname]
    if !ok {
        return
    }
    h.mutex.Unlock()

    room.mutex.Lock()
    delete(room.clients, client)
    empty := (len(room.clients) == 0)
    room.mutex.Unlock()

    if empty {
        h.mutex.Lock()
        if r, ok := h.rooms[client.Roomname]; ok && len(r.clients) == 0 {
            delete(h.rooms, client.Roomname)
        }
        h.mutex.Unlock()
    } else if (hub.notifs) {
        log.Printf("client `%v` from room `%v` has disconnected", client.Username, client.Roomname)
        hub.broadcast(client.Roomname,
            ServerMessage{
                Typ: "message",
                Content: fmt.Sprintf("[user %v has disconnected]", client.Username),
                Username: "admin",
                Timestamp: time.Now().Format(time.RFC850),
            },
        )
    }
}

// does not save messages to DB, because it is also used for notifications. maybe create a separate function for that?
func (h *Hub) broadcast(roomName string, msg ServerMessage) {
    h.mutex.Lock()
    defer h.mutex.Unlock()
    room, ok := h.rooms[roomName]
    if !ok {
        return
    }

    room.mutex.Lock()
    for client := range room.clients {
        // TODO: we send to every client, even that who has sent the message. this could be shifted to the client-side code to save bandwidth
        select {
        case client.Send <- msg:
        default:
            log.Printf("client `%v`: send channel buffer full", client.Username)
        }
    }
    room.mutex.Unlock()
}

const createTableCommand = `CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    room TEXT NOT NULL,
    username TEXT NOT NULL,
    content TEXT NOT NULL,
    timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
);`
func initDB() {
    var err error
    db, err = sql.Open("sqlite3", "./chat.db")
    if err != nil {
        log.Fatal(err)
    }

    _, err = db.Exec(createTableCommand)
    if err != nil {
        log.Fatal(err)
    }
}

func saveMessage(room string, username string, content string) (Message, error) {
    result, err := db.Exec("INSERT INTO messages (room, username, content) VALUES (?, ?, ?)",
        room, username, content)
    if err != nil {
        return Message{}, err
    }
    id, _ := result.LastInsertId()

    var msg Message
    err = db.QueryRow("SELECT id, room, username, content, timestamp FROM messages WHERE id = ?", id).
        Scan(&msg.Id, &msg.Roomname, &msg.Username, &msg.Content, &msg.Timestamp)
    return msg, err
}

func getLastMessages(room string, limit int) ([]Message, error) {
    rows, err := db.Query("SELECT id, room, username, content, timestamp FROM messages WHERE room = ? ORDER BY timestamp DESC LIMIT ?",
        room, limit)
    if err != nil {
        return nil, err
    }
    defer rows.Close()

    var messages []Message
    for rows.Next() {
        var msg Message
        err := rows.Scan(&msg.Id, &msg.Roomname, &msg.Username, &msg.Content, &msg.Timestamp)
        if err != nil {
            return nil, err
        }
        messages = append(messages, msg)
    }

    slices.Reverse(messages)
    return messages, nil
}

func isValidMessage(msg string) bool {
    return msg != "" && len(msg) < 256
}

const historyDepth = 50
const channelBufferSize = 256
func handleWebSocket(w http.ResponseWriter, r *http.Request) {
    conn, err := websocket.Accept(w, r, nil)
    if err != nil {
        log.Printf("websocket.accept error: %v", err)
        return
    }
    defer conn.Close(websocket.StatusInternalError, "closed")
    ctx := r.Context()

    // first message must be a join request
    var joinMsg ClientMessage
    err = wsjson.Read(ctx, conn, &joinMsg)
    if err != nil || joinMsg.Typ != "join" || joinMsg.Username == "" || joinMsg.Roomname == "" {
        wsjson.Write(ctx, conn, ServerMessage{Typ: "error", Content: "invalid join"})
        conn.Close(websocket.StatusPolicyViolation, "invalid join")
        log.Printf("received an invalid join message from a new client: %v\n", joinMsg)
        return
    }

    client := &Client{
        Conn: conn,
        Username: joinMsg.Username,
        Roomname: joinMsg.Roomname,
        Send: make(chan ServerMessage, channelBufferSize),
    }

    history, err := getLastMessages(client.Roomname, historyDepth)
    if err != nil {
        log.Printf("db history load error: %v", err)
    } else {
        client.Send <- ServerMessage{Typ: "history", Messages: history}
    }

    hub.addClient(client)
    defer hub.removeClient(client)
    go client.writeProc(ctx)

    for {
        var msg ClientMessage
        err := wsjson.Read(ctx, conn, &msg)
        if err != nil {
            break
        }

        switch msg.Typ {
        case "message":
            // TODO: add reporting to the client?
            if !isValidMessage(msg.Content) {
                continue
            }
            savedMsg, err := saveMessage(client.Roomname, client.Username, msg.Content)
            if err != nil {
                log.Printf("db message save error: %v", err)
                continue
            }
            broadcastMsg := ServerMessage{
                Typ: "message",
                Username: client.Username,
                Content: savedMsg.Content,
                Timestamp: savedMsg.Timestamp,
            }
            hub.broadcast(client.Roomname, broadcastMsg)
        default:
            log.Printf("unknown message type: `%v`\n", msg.Typ)
        }
    }
}

var hub *Hub
var db *sql.DB
func init() {
    hub = &Hub{rooms: make(map[string]*Room), notifs: false}
    initDB()
}

const port = ":4220"
func main() {
    defer db.Close()

    http.Handle("/", http.FileServer(http.Dir("./static")))
    http.HandleFunc("/ws", handleWebSocket)

    log.Printf("Server starting on localhost%s", port)
    log.Fatal(http.ListenAndServe(port, nil))
}
