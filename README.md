# go-chat

A lightweight, real-time chat application built with Go, WebSockets, and SQLite.

## Features

- **Real-time Messaging**: Uses the `github.com/coder/websocket` library for high-performance, low-latency communication.
- **Multiple Rooms**: Users can join specific chat rooms by name.
- **Persistent History**: All messages are stored in a local SQLite database and retrieved when joining a room.
- **Simple Frontend**: Includes a minimal HTML/JavaScript client for immediate use.
- **Concurrency-Safe**: Backend handles multiple rooms and clients using Go's concurrency primitives (channels, mutexes).

The server will start on `http://localhost:4220`.

## Project Structure

- `server.go`: The core backend logic, WebSocket handler, and database interactions.
- `static/`: Contains the frontend assets.
  - `index.html`: The web client.
- `chat.db`: SQLite database file (created automatically on first run).
- `go.mod` / `go.sum`: Go module definitions.

## Usage

1. Open your browser and navigate to `http://localhost:4220`.
2. Enter a **Username** and a **Room** name.
3. Click **Join**.
4. Type messages in the input field and press **Send** to chat in real-time.

## API / Protocol

The application uses a simple JSON-based protocol over WebSockets:

### Client Messages
- **Join**: `{ "type": "join", "username": "alice", "room": "general" }`
- **Message**: `{ "type": "message", "content": "Hello, world!" }`

### Server Messages
- **History**: `{ "type": "history", "messages": [...] }`
- **Message**: `{ "type": "message", "username": "alice", "content": "...", "timestamp": "..." }`
- **Error**: `{ "type": "error", "content": "..." }`
