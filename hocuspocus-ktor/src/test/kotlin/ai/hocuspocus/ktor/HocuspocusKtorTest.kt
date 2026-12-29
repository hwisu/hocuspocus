package ai.hocuspocus.ktor

import ai.hocuspocus.core.AuthenticatePayload
import ai.hocuspocus.core.ConfigurePayload
import ai.hocuspocus.core.HocuspocusAuthenticator
import ai.hocuspocus.core.HocuspocusConfiguration
import ai.hocuspocus.core.HocuspocusExtension
import ai.hocuspocus.core.HocuspocusServer
import ai.hocuspocus.protocol.AuthMessageType
import ai.hocuspocus.protocol.AuthenticationCodec
import ai.hocuspocus.protocol.ClientAuthentication
import ai.hocuspocus.protocol.FrameCodec
import ai.hocuspocus.protocol.Lib0Reader
import ai.hocuspocus.protocol.MessageType
import ai.hocuspocus.protocol.RoutingKey
import ai.hocuspocus.yks.YksDocumentFactory
import io.ktor.client.plugins.websocket.ClientWebSocketSession
import io.ktor.client.plugins.websocket.WebSockets
import io.ktor.client.plugins.websocket.webSocket
import io.ktor.client.request.prepareGet
import io.ktor.server.application.install
import io.ktor.server.application.plugin
import io.ktor.server.testing.testApplication
import io.ktor.websocket.ChannelOverflow
import io.ktor.websocket.CloseReason
import io.ktor.websocket.Frame
import io.ktor.websocket.close
import io.ktor.websocket.readBytes
import io.ktor.websocket.readReason
import io.ktor.websocket.send
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import io.ktor.server.websocket.WebSockets as ServerWebSockets

class HocuspocusKtorTest {
    @Test
    fun `native heartbeat still closes an authenticated client that ignores pings`() = testApplication {
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(
                documentFactory = YksDocumentFactory(), allowAnonymous = true, timeout = 300.milliseconds,
            ),
        )
        application { install(HocuspocusKtor) { use(server) } }
        val websocketClient = createClient { install(WebSockets) }
        websocketClient.prepareGet("ws://localhost/collab").body<ClientWebSocketSession, Unit> { session ->
            session.send(
                Frame.Binary(
                    true,
                    FrameCodec.encode(
                        RoutingKey("unresponsive"), MessageType.Auth,
                        AuthenticationCodec.encodeClient(ClientAuthentication("token", "4.11.0")),
                    ),
                ),
            )
            var authenticated = false
            var pingReceived = false
            val code = withTimeout(3.seconds) {
                var closeCode: Short? = null
                while (closeCode == null) {
                    when (val frame = session.incoming.receive()) {
                        is Frame.Binary -> if (FrameCodec.decode(frame.data).type == MessageType.Auth) {
                            authenticated = true
                        }
                        is Frame.Ping -> pingReceived = true // deliberately do not answer
                        is Frame.Close -> {
                            closeCode = checkNotNull(frame.readReason()).code
                            session.send(frame)
                        }
                        else -> Unit
                    }
                }
                closeCode
            }
            assertTrue(authenticated)
            assertTrue(pingReceived)
            assertEquals(CloseReason.Codes.INTERNAL_ERROR.code, code)
        }
    }

    @Test
    fun `transport observer records metadata before and after cleanup and cannot break delivery`() = testApplication {
        val completed = CompletableDeferred<HocuspocusTransportDiagnostic>()
        val snapshots = java.util.concurrent.CopyOnWriteArrayList<HocuspocusTransportDiagnostic>()
        val server = HocuspocusServer(HocuspocusConfiguration<Unit>(documentFactory = YksDocumentFactory()))
        application {
            install(HocuspocusKtor) {
                use(server)
                onTransportDiagnostic = { _, snapshot ->
                    snapshots.add(snapshot)
                    if (snapshot.phase == "closed") completed.complete(snapshot)
                    if (snapshot.phase == "opened") error("observer unavailable")
                }
            }
        }
        val websocketClient = createClient { install(WebSockets) }
        websocketClient.webSocket(path = "/collab") {
            send(Frame.Binary(true, byteArrayOf(MessageType.Pong.wireValue.toByte())))
            close(CloseReason(CloseReason.Codes.NORMAL, "not included in diagnostic"))
        }
        val final = withTimeout(2.seconds) { completed.await() }
        assertEquals(listOf("opened", "ending", "closed"), snapshots.map { it.phase })
        assertEquals(1, snapshots.map { it.socketId }.distinct().size)
        assertEquals(1L, final.receivedMessages)
        assertTrue(final.lastReceivedAgeMs != null)
        assertTrue(final.cleanupDurationMs != null)
        assertFalse(final.toString().contains("not included in diagnostic"))
    }

    @Test
    fun `starts the collaboration server and extensions with the Ktor application`() = testApplication {
        val configured = CompletableDeferred<Unit>()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                extensions = listOf(
                    object : HocuspocusExtension<Unit> {
                        override suspend fun onConfigure(payload: ConfigurePayload<Unit>) {
                            configured.complete(Unit)
                        }
                    },
                ),
            ),
        )
        application {
            install(HocuspocusKtor) { use(server) }
        }

        startApplication()

        assertTrue(server.isStarted)
        withTimeout(2.seconds) { configured.await() }
    }

    @Test
    fun `installs a Ktor websocket route and forwards request context`() = testApplication {
        val authenticatedHeader = CompletableDeferred<String?>()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = HocuspocusAuthenticator { payload ->
                    if (payload.token != "token") error("invalid token")
                },
                extensions = listOf(
                    object : HocuspocusExtension<String> {
                        override suspend fun onAuthenticate(payload: AuthenticatePayload<String>) {
                            authenticatedHeader.complete(
                                payload.attempt.request.headers["x-tenant"]?.singleOrNull(),
                            )
                        }
                    },
                ),
            ),
        )
        application {
            install(HocuspocusKtor) {
                path = "/collab"
                use(server) { request.headers["X-Tenant"] ?: "missing" }
            }
        }
        val websocketClient = createClient { install(WebSockets) }

        websocketClient.webSocket(
            path = "/collab",
            request = { headers.append("X-Tenant", "tenant-a") },
        ) {
            send(
                Frame.Binary(
                    fin = true,
                    data = FrameCodec.encode(
                        RoutingKey("ktor-doc"),
                        MessageType.Auth,
                        AuthenticationCodec.encodeClient(ClientAuthentication("token", "4.7.0")),
                    ),
                ),
            )
            val response = FrameCodec.decode((incoming.receive() as Frame.Binary).readBytes())
            assertEquals(MessageType.Auth, response.type)
            val reader = Lib0Reader(response.payload)
            assertEquals(AuthMessageType.Authenticated.wireValue, reader.readVarUint())
            assertEquals("read-write", reader.readVarString())
            assertEquals("tenant-a", withTimeout(2.seconds) { authenticatedHeader.await() })
        }
    }

    @Test
    fun `shuts down the collaboration server with the Ktor application`() {
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(documentFactory = YksDocumentFactory()),
        )
        testApplication {
            application {
                install(HocuspocusKtor) { use(server) }
            }
            startApplication()
        }

        assertFailsWith<IllegalStateException> {
            runBlocking { server.start() }
        }
    }

    @Test
    fun `requires a finite application shutdown timeout`() {
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(documentFactory = YksDocumentFactory()),
        )
        val configuration = HocuspocusKtorConfiguration().apply {
            use(server)
            shutdownTimeout = Duration.INFINITE
        }

        assertFailsWith<IllegalArgumentException> { configuration.validate() }
        runBlocking { server.shutdown() }
    }

    @Test
    fun `auto installed websocket channels use configured finite capacities`() = testApplication {
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(documentFactory = YksDocumentFactory()),
        )
        application {
            install(HocuspocusKtor) {
                webSocketIncomingQueueCapacity = 17
                webSocketOutgoingQueueCapacity = 19
                use(server)
            }

            val channels = plugin(ServerWebSockets).channelsConfig
            assertEquals(17, channels.incoming.capacity)
            assertEquals(19, channels.outgoing.capacity)
        }
    }

    @Test
    fun `transport byte budget includes a frame blocked in the Ktor sender`() = runBlocking {
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val sendStarted = CompletableDeferred<Unit>()
        val releaseSend = CompletableDeferred<Unit>()
        val transport = KtorSocketTransport(
            scope = scope,
            capacity = 1,
            byteCapacity = 4,
            sendBinary = {
                sendStarted.complete(Unit)
                releaseSend.await()
            },
        )

        assertTrue(transport.send(ByteArray(4)))
        withTimeout(2.seconds) { sendStarted.await() }
        assertFalse(transport.send(byteArrayOf(1)))
        assertEquals(4L, transport.queuedBytes.get())
        assertEquals(1L, transport.sendRejectedCount.get())
        assertTrue(transport.sendStarted.get() != 0L)

        releaseSend.complete(Unit)
        transport.finish(2.seconds)
        assertEquals(1L, transport.sentMessages.get())
        assertEquals(0L, transport.queuedBytes.get())
        assertEquals(0L, transport.sendStarted.get())
        assertFalse(transport.isOpen)
        scope.cancel()
    }

    @Test
    fun `transport finish cancels a sender that cannot drain before its deadline`() = runBlocking {
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val sendStarted = CompletableDeferred<Unit>()
        val transport = KtorSocketTransport(
            scope = scope,
            capacity = 1,
            byteCapacity = 4,
            sendBinary = {
                sendStarted.complete(Unit)
                CompletableDeferred<Unit>().await()
            },
        )

        assertTrue(transport.send(ByteArray(4)))
        withTimeout(2.seconds) { sendStarted.await() }
        transport.finish(20.milliseconds)

        assertFalse(transport.isOpen)
        scope.cancel()
    }

    @Test
    fun `requires positive websocket channel capacities`() {
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(documentFactory = YksDocumentFactory()),
        )
        val configuration = HocuspocusKtorConfiguration().apply {
            use(server)
            webSocketIncomingQueueCapacity = 0
        }

        assertFailsWith<IllegalArgumentException> { configuration.validate() }
        runBlocking { server.shutdown() }
    }

    @Test
    fun `rejects preinstalled unlimited websocket channels by default`() {
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(documentFactory = YksDocumentFactory()),
        )

        assertFailsWith<IllegalStateException> {
            testApplication {
                application {
                    install(ServerWebSockets)
                    install(HocuspocusKtor) {
                        installWebSockets = false
                        use(server)
                    }
                }
                startApplication()
            }
        }
        runBlocking { server.shutdown() }
    }

    @Test
    fun `accepts preinstalled bounded websocket channels`() = testApplication {
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(documentFactory = YksDocumentFactory()),
        )
        application {
            install(ServerWebSockets) {
                channels {
                    incoming = bounded(7, ChannelOverflow.CLOSE)
                    outgoing = bounded(11, ChannelOverflow.SUSPEND)
                }
            }
            install(HocuspocusKtor) {
                installWebSockets = false
                use(server)
            }
        }

        startApplication()
    }
}
