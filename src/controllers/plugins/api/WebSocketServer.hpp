// SPDX-FileCopyrightText: 2025 Contributors to Chatterino <https://chatterino.com>
//
// SPDX-License-Identifier: MIT

#pragma once
#ifdef CHATTERINO_HAVE_PLUGINS

#    include "common/websockets/WebSocketServer.hpp"

#    include <sol/protected_function.hpp>
#    include <sol/types.hpp>

namespace chatterino {
class Plugin;
}

namespace chatterino::lua::api {

/**
 * @lua@class c2.WebSocketServer
 */
class WebSocketServer
{
public:
    WebSocketServer();
    ~WebSocketServer();

    static void createUserType(sol::table &c2, Plugin *plugin);

    /**
     * Closes the active client connection (server keeps listening).
     *
     * @exposed c2.WebSocketServer:close_connection
     */
    void closeConnection();

    /**
     * Sends a text message to the connected client.
     *
     * @lua@param data string
     * @exposed c2.WebSocketServer:send_text
     */
    void sendText(const QByteArray &data);

    /**
     * Returns true if a client is currently connected.
     *
     * @lua@return boolean
     * @exposed c2.WebSocketServer:is_connected
     */
    bool isConnected() const;

private:
    /**
     * @lua@field on_connect fun()|nil Handler called when a client connects.
     */
    sol::main_function onConnect;
    /**
     * @lua@field on_disconnect fun()|nil Handler called when a client disconnects.
     */
    sol::main_function onDisconnect;
    /**
     * @lua@field on_message fun(data: string)|nil Handler called when a text
     * message is received.
     */
    sol::main_function onMessage;

    // Owns the server lifetime
    std::unique_ptr<chatterino::WebSocketServer> server_;
    Plugin *plugin_ = nullptr;

    friend class WebSocketServerListenerProxy;
};

}  // namespace chatterino::lua::api

#endif
