// SPDX-FileCopyrightText: 2025 Contributors to Chatterino <https://chatterino.com>
//
// SPDX-License-Identifier: MIT

#include "common/websockets/WebSocketServer.hpp"

#include "common/QLogging.hpp"
#include "util/OnceFlag.hpp"
#include "util/RenameThread.hpp"

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/strand.hpp>
#include <boost/beast/core/bind_handler.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/core/tcp_stream.hpp>
#include <boost/beast/websocket/stream.hpp>
#include <boost/system/error_code.hpp>

#include <deque>
#include <mutex>
#include <thread>

namespace chatterino::ws::detail {

namespace asio = boost::asio;
namespace beast = boost::beast;
using error_code = boost::system::error_code;

class ServerSession;

/// Implementation of the WebSocket server.
class WebSocketServerImpl
{
public:
    WebSocketServerImpl(uint16_t port,
                       std::unique_ptr<WebSocketServerListener> listener);
    ~WebSocketServerImpl();

    void sendText(const QByteArray &data);
    void closeConnection();
    bool isConnected() const;

    // Called from the server session
    void onSessionConnect(ServerSession *session);
    void onSessionDisconnect(ServerSession *session);
    void onTextMessage(QByteArray data);

private:
    void doAccept();
    void onAccept(error_code ec, asio::ip::tcp::socket socket);

    asio::io_context ioc_{1};
    asio::ip::tcp::acceptor acceptor_;
    asio::executor_work_guard<asio::io_context::executor_type> work_;
    std::unique_ptr<std::thread> ioThread_;

    std::shared_ptr<ServerSession> activeSession_;
    mutable std::mutex sessionMutex_;

    std::unique_ptr<WebSocketServerListener> listener_;
    bool closing_ = false;
    OnceFlag shutdownFlag;
};

/// Represents a single connected WebSocket client.
class ServerSession : public std::enable_shared_from_this<ServerSession>
{
public:
    using Stream = beast::websocket::stream<beast::tcp_stream>;

    explicit ServerSession(Stream stream, WebSocketServerImpl *parent);
    ~ServerSession();

    void run();
    void close();
    void sendText(const QByteArray &data);

private:
    void onWsHandshake(error_code ec);
    void doRead();
    void onRead(error_code ec, size_t bytesRead);
    void doWrite();
    void onWrite(error_code ec, size_t /*bytesWritten*/);
    void fail(error_code ec, QStringView op);

    Stream stream_;
    beast::flat_buffer readBuffer_;
    std::deque<QByteArray> writeQueue_;
    bool isSending_ = false;
    bool isClosing_ = false;
    WebSocketServerImpl *parent_;
};

// ============================================================================
// ServerSession Implementation
// ============================================================================

ServerSession::ServerSession(Stream stream, WebSocketServerImpl *parent)
    : stream_(std::move(stream))
    , parent_(parent)
{
}

ServerSession::~ServerSession()
{
    qCDebug(chatterinoWebsocket) << "ServerSession destroyed";
}

void ServerSession::run()
{
    stream_.set_option(beast::websocket::stream_base::timeout::suggested(
        beast::role_type::server));
    stream_.set_option(
        beast::websocket::stream_base::decorator{[](auto &res) {
            res.set(beast::http::field::server,
                    "Chatterino-WebSocketServer/1.0");
        }});

    stream_.async_accept(beast::bind_front_handler(
        &ServerSession::onWsHandshake, this->shared_from_this()));
}

void ServerSession::onWsHandshake(error_code ec)
{
    if (ec)
    {
        this->fail(ec, u"WS handshake");
        return;
    }

    qCDebug(chatterinoWebsocket) << "WebSocket server handshake done";

    parent_->onSessionConnect(this);

    this->doRead();
}

void ServerSession::doRead()
{
    stream_.async_read(
        readBuffer_, beast::bind_front_handler(&ServerSession::onRead,
                                               this->shared_from_this()));
}

void ServerSession::onRead(error_code ec, size_t bytesRead)
{
    if (isClosing_)
    {
        return;
    }

    if (ec)
    {
        // Treat "normal" close as not an error
        if (ec != beast::websocket::error::closed)
        {
            this->fail(ec, u"read");
        }
        return;
    }

    QByteArray data{static_cast<const char *>(readBuffer_.cdata().data()),
                    static_cast<QByteArray::size_type>(bytesRead)};
    readBuffer_.consume(bytesRead);

    if (stream_.got_text())
    {
        qCDebug(chatterinoWebsocket) << "WebSocket server received:" << data;
        // Notify the parent server about the message
        if (parent_)
        {
            parent_->onTextMessage(std::move(data));
        }
    }

    this->doRead();
}

void ServerSession::doWrite()
{
    if (isSending_ || writeQueue_.empty())
    {
        return;
    }

    isSending_ = true;
    const auto &data = writeQueue_.front();

    stream_.async_write(
        asio::buffer(data),
        beast::bind_front_handler(&ServerSession::onWrite,
                                  this->shared_from_this()));
}

void ServerSession::onWrite(error_code ec, size_t /*bytesWritten*/)
{
    if (!writeQueue_.empty())
    {
        writeQueue_.pop_front();
    }
    isSending_ = false;

    if (ec)
    {
        this->fail(ec, u"write");
        return;
    }

    this->doWrite();
}

void ServerSession::sendText(const QByteArray &data)
{
    asio::post(stream_.get_executor(), [self{this->shared_from_this()}, data] {
        if (!self->isClosing_)
        {
            self->writeQueue_.push_back(data);
            self->doWrite();
        }
    });
}

void ServerSession::close()
{
    asio::post(stream_.get_executor(), [self{this->shared_from_this()}] {
        if (!self->isClosing_)
        {
            self->isClosing_ = true;
            self->stream_.async_close(
                beast::websocket::close_code::normal,
                [self](error_code) {
                    // Connection closed
                });
        }
    });
}

void ServerSession::fail(error_code ec, QStringView op)
{
    qCDebug(chatterinoWebsocket) << "WebSocket server error in" << op << ":"
                                  << QString::fromStdString(ec.message());

    if (!isClosing_)
    {
        isClosing_ = true;
        parent_->onSessionDisconnect(this);
    }

    beast::get_lowest_layer(stream_).socket().close(ec);
}

// ============================================================================
// WebSocketServerImpl Implementation
// ============================================================================

WebSocketServerImpl::WebSocketServerImpl(
    uint16_t port, std::unique_ptr<WebSocketServerListener> listener)
    : acceptor_(ioc_)
    , work_(ioc_.get_executor())
    , listener_(std::move(listener))
{
    error_code ec;

    // Bind and listen
    asio::ip::tcp::endpoint endpoint(asio::ip::tcp::v4(), port);
    acceptor_.open(endpoint.protocol(), ec);
    if (ec)
    {
        throw std::runtime_error(
            std::string("Failed to open acceptor: ") + ec.message());
    }

    acceptor_.set_option(asio::ip::tcp::acceptor::reuse_address(true), ec);
    if (ec)
    {
        qCWarning(chatterinoWebsocket)
            << "Failed to set reuse_address:" << QString::fromStdString(ec.message());
    }

    acceptor_.bind(endpoint, ec);
    if (ec)
    {
        throw std::runtime_error(std::string("Failed to bind to port ") +
                                 std::to_string(port) + ": " + ec.message());
    }

    acceptor_.listen(asio::socket_base::max_listen_connections, ec);
    if (ec)
    {
        throw std::runtime_error(
            std::string("Failed to listen: ") + ec.message());
    }

    // Start the IO thread
    ioThread_ = std::make_unique<std::thread>([this] {
        this->ioc_.run();
        this->shutdownFlag.set();
    });

    renameThread(*ioThread_, "WS-Server");

    // Start accepting connections
    asio::post(ioc_, [this] { this->doAccept(); });

    qCDebug(chatterinoWebsocket)
        << "WebSocket server listening on localhost:" << port;
}

WebSocketServerImpl::~WebSocketServerImpl()
{
    // Mark as closing to prevent new operations
    {
        std::lock_guard g(sessionMutex_);
        closing_ = true;
    }

    // Close the acceptor to stop accepting new connections
    error_code ec;
    acceptor_.close(ec);

    // Close the active session if any
    {
        std::lock_guard g(sessionMutex_);
        if (activeSession_)
        {
            activeSession_->close();
            activeSession_ = nullptr;
        }
    }

    // Post a stop to the io_context and reset work
    // This allows the io thread to exit
    asio::post(ioc_, [this] { this->ioc_.stop(); });
    work_.reset();

    // Non-blocking: detach the thread if it's still running
    // The thread will exit when ioc_.stop() is processed
    if (ioThread_)
    {
        if (ioThread_->joinable())
        {
            // Try to join with a very short timeout via the flag
            if (shutdownFlag.waitFor(std::chrono::milliseconds{100}))
            {
                ioThread_->join();
                qCDebug(chatterinoWebsocket) << "WebSocket server shut down gracefully";
            }
            else
            {
                // Don't wait - let the thread clean up in background
                // This prevents GUI blocking during plugin reload
                ioThread_->detach();
                qCDebug(chatterinoWebsocket) << "WebSocket server thread detached";
            }
        }
        ioThread_ = nullptr;
    }
}

void WebSocketServerImpl::doAccept()
{
    acceptor_.async_accept(
        asio::make_strand(ioc_),
        [this](error_code ec, asio::ip::tcp::socket socket) {
            this->onAccept(ec, std::move(socket));
        });
}

void WebSocketServerImpl::onAccept(error_code ec,
                                   asio::ip::tcp::socket socket)
{
    if (ec)
    {
        if (ec != asio::error::operation_aborted)
        {
            qCDebug(chatterinoWebsocket)
                << "Accept error:" << QString::fromStdString(ec.message());
        }
        // Only retry if we're not shutting down
        if (!closing_)
        {
            doAccept();
        }
        return;
    }

    if (closing_)
    {
        // Ignore new connections during shutdown
        return;
    }

    qCDebug(chatterinoWebsocket) << "Client accepted from"
                                  << QString::fromStdString(
                                         socket.remote_endpoint().address().to_string());

    auto session = std::make_shared<ServerSession>(
        ServerSession::Stream(std::move(socket)), this);

    {
        std::lock_guard g(sessionMutex_);
        activeSession_ = session;
    }

    asio::post(ioc_, [session] { session->run(); });

    // Accept next client if not shutting down
    if (!closing_)
    {
        doAccept();
    }
}

void WebSocketServerImpl::sendText(const QByteArray &data)
{
    std::lock_guard g(sessionMutex_);
    if (activeSession_)
    {
        activeSession_->sendText(data);
    }
}

void WebSocketServerImpl::closeConnection()
{
    std::lock_guard g(sessionMutex_);
    if (activeSession_)
    {
        activeSession_->close();
    }
}

bool WebSocketServerImpl::isConnected() const
{
    std::lock_guard g(sessionMutex_);
    return activeSession_ != nullptr;
}

void WebSocketServerImpl::onSessionConnect(ServerSession *session)
{
    if (listener_)
    {
        listener_->onConnect();
    }
}

void WebSocketServerImpl::onSessionDisconnect(ServerSession *session)
{
    {
        std::lock_guard g(sessionMutex_);
        if (activeSession_.get() == session)
        {
            activeSession_ = nullptr;
        }
    }

    if (listener_)
    {
        listener_->onDisconnect();
    }
}

void WebSocketServerImpl::onTextMessage(QByteArray data)
{
    if (listener_)
    {
        listener_->onTextMessage(std::move(data));
    }
}

}  // namespace chatterino::ws::detail

// ============================================================================
// Public WebSocketServer Implementation
// ============================================================================

namespace chatterino {

WebSocketServer::WebSocketServer(
    uint16_t port, std::unique_ptr<WebSocketServerListener> listener)
{
    impl_ = std::make_unique<ws::detail::WebSocketServerImpl>(port,
                                                              std::move(listener));
}

WebSocketServer::~WebSocketServer()
{
    if (impl_)
    {
        impl_.reset();
    }
}

void WebSocketServer::sendText(const QByteArray &data)
{
    if (impl_)
    {
        impl_->sendText(data);
    }
}

void WebSocketServer::closeConnection()
{
    if (impl_)
    {
        impl_->closeConnection();
    }
}

bool WebSocketServer::isConnected() const
{
    if (!impl_)
    {
        return false;
    }
    return impl_->isConnected();
}

}  // namespace chatterino
