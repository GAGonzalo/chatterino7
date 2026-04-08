// SPDX-FileCopyrightText: 2025 Contributors to Chatterino <https://chatterino.com>
//
// SPDX-License-Identifier: MIT

#include "controllers/plugins/api/WebSocketServer.hpp"

#ifdef CHATTERINO_HAVE_PLUGINS

#    include "controllers/plugins/Plugin.hpp"
#    include "controllers/plugins/SolTypes.hpp"
#    include "util/PostToThread.hpp"

#    include <sol/table.hpp>

namespace chatterino::lua::api {

/// Proxy that dispatches WebSocket server events from the IO thread to the GUI
/// thread, then calls Lua.
class WebSocketServerListenerProxy final : public WebSocketServerListener
{
public:
    explicit WebSocketServerListenerProxy(std::weak_ptr<WebSocketServer> target)
        : target_(std::move(target))
    {
    }

    void onConnect() override
    {
        auto target = target_;
        runInGuiThread([target] {
            auto strong = target.lock();
            if (strong && strong->onConnect)
            {
                loggedVoidCall(strong->onConnect,
                               u"WebSocketServer.on_connect", strong->plugin_);
            }
        });
    }

    void onDisconnect() override
    {
        auto target = target_;
        runInGuiThread([target] {
            auto strong = target.lock();
            if (strong && strong->onDisconnect)
            {
                loggedVoidCall(strong->onDisconnect,
                               u"WebSocketServer.on_disconnect",
                               strong->plugin_);
            }
        });
    }

    void onTextMessage(QByteArray data) override
    {
        auto target = target_;
        runInGuiThread([target, data{std::move(data)}] {
            auto strong = target.lock();
            if (strong && strong->onMessage)
            {
                loggedVoidCall(strong->onMessage,
                               u"WebSocketServer.on_message", strong->plugin_,
                               data);
            }
        });
    }

private:
    std::weak_ptr<WebSocketServer> target_;
};

WebSocketServer::WebSocketServer() = default;

WebSocketServer::~WebSocketServer() = default;

void WebSocketServer::createUserType(sol::table &c2, Plugin *plugin)
{
    c2.new_usertype<WebSocketServer>(
        "WebSocketServer",
        sol::factories([plugin](uint16_t port, sol::table opts) {
            if (!plugin->hasNetworkPermission())
            {
                throw std::runtime_error(
                    "Plugin does not have network permission");
            }

            auto self = std::make_shared<WebSocketServer>();
            self->plugin_ = plugin;

            // Extract optional callbacks
            sol::optional<sol::main_function> onConn =
                opts["on_connect"];
            sol::optional<sol::main_function> onDisc =
                opts["on_disconnect"];
            sol::optional<sol::main_function> onMsg = opts["on_message"];

            if (onConn)
            {
                self->onConnect = std::move(*onConn);
            }
            if (onDisc)
            {
                self->onDisconnect = std::move(*onDisc);
            }
            if (onMsg)
            {
                self->onMessage = std::move(*onMsg);
            }

            // Create the server. If binding fails, this throws
            // std::runtime_error which becomes a Lua error.
            self->server_ = std::make_unique<chatterino::WebSocketServer>(
                port, std::make_unique<WebSocketServerListenerProxy>(self));

            return self;
        }),
        "on_connect",
        sol::property([](WebSocketServer &ws) { return ws.onConnect; },
                      [](WebSocketServer &ws, sol::main_function fn) {
                          ws.onConnect = std::move(fn);
                      }),
        "on_disconnect",
        sol::property([](WebSocketServer &ws) { return ws.onDisconnect; },
                      [](WebSocketServer &ws, sol::main_function fn) {
                          ws.onDisconnect = std::move(fn);
                      }),
        "on_message",
        sol::property([](WebSocketServer &ws) { return ws.onMessage; },
                      [](WebSocketServer &ws, sol::main_function fn) {
                          ws.onMessage = std::move(fn);
                      }),
        "close_connection", &WebSocketServer::closeConnection,  //
        "send_text", &WebSocketServer::sendText,                //
        "is_connected", &WebSocketServer::isConnected           //
    );
}

void WebSocketServer::closeConnection()
{
    if (server_)
    {
        server_->closeConnection();
    }
}

void WebSocketServer::sendText(const QByteArray &data)
{
    if (server_)
    {
        server_->sendText(data);
    }
}

bool WebSocketServer::isConnected() const
{
    if (!server_)
    {
        return false;
    }
    return server_->isConnected();
}

}  // namespace chatterino::lua::api

#endif
