package main

// TODO: add database testing, somehow

import (
    "context"
    "strings"
    "time"
    "testing"
    "net/http/httptest"
    "net/http"
    "github.com/coder/websocket"
    "github.com/coder/websocket/wsjson"
)

const timeout = 5
func TestJoinRoom(t *testing.T) {
    server := httptest.NewServer(http.HandlerFunc(handleWebSocket))
    defer server.Close()

    ctx, cancel := context.WithTimeout(context.Background(), timeout*time.Second)
    defer cancel()

    wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
    conn, _, err := websocket.Dial(ctx, wsURL, nil) // nil should be the default opts?
    if err != nil {
        t.Fatalf("failed to dial websocket: %v", err)
    }
    defer conn.Close(websocket.StatusNormalClosure, "")

    message := ClientMessage{
        Typ: "join",
        Username: "testuser",
        Roomname: "testroom",
    }
    err = wsjson.Write(ctx, conn, message)
    if err != nil {
        t.Fatalf("failed to send `join` message: %v", err)
    }

    var response ServerMessage
    err = wsjson.Read(ctx, conn, &response)
    if err != nil {
        t.Fatalf("failed to read response: %v", err)
    }
    if response.Typ != "history" {
        t.Errorf("expected of Type `history`, got `%s`", response.Typ)
    }
}

func connectAndJoin(t *testing.T, ctx context.Context, url, username, room string) (*websocket.Conn, ServerMessage) {
    conn, _, err := websocket.Dial(ctx, url, nil)
    if err != nil {
        t.Fatal(err)
    }

    joinMsg := ClientMessage{Typ: "join", Username: username, Roomname: room}
    err = wsjson.Write(ctx, conn, joinMsg)
    if err != nil {
        t.Fatal(err)
    }

    var response ServerMessage
    wsjson.Read(ctx, conn, &response)

    return conn, response
}

func checkMessageReceived(t *testing.T, ctx context.Context, conn *websocket.Conn, username string, expected_text string) {
    var response ServerMessage
    wsjson.Read(ctx, conn, &response)
    if expected_text != response.Content {
        t.Fatalf("expected `%v` response, got `%v`", expected_text, response.Content)
    }
}

func TestBroadcast(t *testing.T) {
    notifs := hub.notifs
    hub.notifs = false

    server := httptest.NewServer(http.HandlerFunc(handleWebSocket))
    defer server.Close()

    ctx, cancel := context.WithTimeout(context.Background(), timeout*time.Second)
    defer cancel()

    room := "testing_room"
    wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

    name1 := "anime"
    conn1, _ := connectAndJoin(t, ctx, wsURL, name1, room)
    defer conn1.Close(websocket.StatusNormalClosure, "")

    name2 := "not anime"
    conn2, _ := connectAndJoin(t, ctx, wsURL, name2, room)
    defer conn2.Close(websocket.StatusNormalClosure, "")

    msg_text := "Hewwo OwO uwu"
    msg := ClientMessage{
        Typ: "message",
        Content: msg_text,
    }
    err := wsjson.Write(ctx, conn1, msg)
    if err != nil {
        t.Fatalf("failed to send test message: %v", err)
    }

    checkMessageReceived(t, ctx, conn2, name1, msg_text)
    checkMessageReceived(t, ctx, conn1, name1, msg_text)

    hub.notifs = notifs
}

func TestHistory(t *testing.T) {
    notifs := hub.notifs
    hub.notifs = false

    server := httptest.NewServer(http.HandlerFunc(handleWebSocket))
    defer server.Close()

    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()

    room := "testing_room"
    wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

    name1 := "anime"
    conn1, response1 := connectAndJoin(t, ctx, wsURL, name1, room)
    defer conn1.Close(websocket.StatusNormalClosure, "")

    name2 := "not anime"
    conn2, response2 := connectAndJoin(t, ctx, wsURL, name2, room)
    defer conn2.Close(websocket.StatusNormalClosure, "")

    if len(response1.Messages) != len(response2.Messages) {
        t.Fatalf("history length mismatch: %d vs %d",
            len(response1.Messages), len(response2.Messages))
    }
    length := len(response1.Messages)

    for i := range length {
        msg1 := response1.Messages[i]
        msg2 := response2.Messages[i]
        if msg1.Content != msg2.Content {
            t.Fatalf("history contect mismatch on id %d: `%v` and `%v`", i, msg1.Content, msg2.Content)
        }
    }

    hub.notifs = notifs
}
