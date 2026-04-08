// SPDX-FileCopyrightText: 2025 Contributors to Chatterino <https://chatterino.com>
//
// SPDX-License-Identifier: MIT

#pragma once

#include <QByteArray>

#include <memory>

namespace chatterino::ws::detail {
class WebSocketServerImpl;
}  // namespace chatterino::ws::detail

namespace chatterino {

/// Listener interface for a WebSocket server.
/// All methods are called from the server's IO thread.
struct WebSocketServerListener {
    virtual ~WebSocketServerListener() = default;

    /// Called when a client connects and the WebSocket handshake succeeds.
    virtual void onConnect() = 0;

    /// Called when the connected client disconnects.
    virtual void onDisconnect() = 0;

    /// Called when a text message is received from the client.
    virtual void onTextMessage(QByteArray data) = 0;
};

/// A simple single-client WebSocket server listening on localhost.
///
/// Only one client is allowed at a time. When a client disconnects, the server
/// starts accepting the next client automatically.
///
/// Destroying this object stops the server and closes any active connection.
class WebSocketServer
{
public:
    /// @param port  TCP port to listen on (e.g. 9001)
    /// @param listener  Event listener — owned by this server
    /// @throws std::runtime_error if the port cannot be bound
    WebSocketServer(uint16_t port,
                    std::unique_ptr<WebSocketServerListener> listener);
    ~WebSocketServer();

    WebSocketServer(const WebSocketServer &) = delete;
    WebSocketServer(WebSocketServer &&) = delete;
    WebSocketServer &operator=(const WebSocketServer &) = delete;
    WebSocketServer &operator=(WebSocketServer &&) = delete;

    /// Send a text message to the currently connected client.
    /// No-op if no client is connected. Thread-safe.
    void sendText(const QByteArray &data);

    /// Close the current connection; the server keeps listening. Thread-safe.
    void closeConnection();

    /// Returns true if a client is currently connected.
    bool isConnected() const;

private:
    std::unique_ptr<ws::detail::WebSocketServerImpl> impl_;
};

}  // namespace chatterino
