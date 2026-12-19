package ai.hocuspocus.yks

import ai.hocuspocus.core.AuthenticatePayload
import ai.hocuspocus.core.AwarenessHookPayload
import ai.hocuspocus.core.AwarenessUpdatePayload
import ai.hocuspocus.core.ChangePayload
import ai.hocuspocus.core.ClientSession
import ai.hocuspocus.core.CloseEvent
import ai.hocuspocus.core.ConnectedPayload
import ai.hocuspocus.core.DocumentHookPayload
import ai.hocuspocus.core.HocuspocusAuthenticator
import ai.hocuspocus.core.HocuspocusConfiguration
import ai.hocuspocus.core.HocuspocusExtension
import ai.hocuspocus.core.HocuspocusRequest
import ai.hocuspocus.core.HocuspocusServer
import ai.hocuspocus.core.MessageHookPayload
import ai.hocuspocus.core.SocketTransport
import ai.hocuspocus.core.StatelessPayload
import ai.hocuspocus.core.StorePayload
import ai.hocuspocus.core.TokenSyncPayload
import ai.hocuspocus.core.TransactionOrigin
import ai.hocuspocus.protocol.AuthMessageType
import ai.hocuspocus.protocol.AuthenticationCodec
import ai.hocuspocus.protocol.AwarenessCodec
import ai.hocuspocus.protocol.AwarenessEntry
import ai.hocuspocus.protocol.ClientAuthentication
import ai.hocuspocus.protocol.FrameCodec
import ai.hocuspocus.protocol.Lib0Reader
import ai.hocuspocus.protocol.Lib0Writer
import ai.hocuspocus.protocol.MessageType
import ai.hocuspocus.protocol.RoutingKey
import ai.hocuspocus.protocol.SyncCodec
import ai.hocuspocus.protocol.SyncMessageType
import dev.yks.YDoc
import dev.yks.YXmlElementType
import dev.yks.YXmlTextType
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.yield
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertSame
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.ZERO
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class HocuspocusServerIntegrationTest {
    @Test
    fun `queued frames retain their payload when the caller reuses its receive buffer`() = runBlocking {
        val received = CompletableDeferred<String>()
        val fixture = server(object : HocuspocusExtension<Unit> {
            override suspend fun onStateless(payload: StatelessPayload<Unit>) {
                received.complete(payload.payload)
            }
        })
        try {
            val bytes = FrameCodec.encode(
                RoutingKey("queued"),
                MessageType.Stateless,
                Lib0Writer().writeVarString("abc").toByteArray(),
            )
            fixture.session.handleBinary(bytes)
            bytes[bytes.lastIndex] = 'X'.code.toByte()
            fixture.session.handleBinary(authFrame("queued"))
            assertEquals("abc", withTimeout(2.seconds) { received.await() })
        } finally {
            fixture.server.shutdown()
        }
    }

    @Test
    fun `ignored awareness states cannot reappear as hook additions or advance clocks`() = runBlocking {
        var ignore = false
        val fixture = server(object : HocuspocusExtension<Unit> {
            override suspend fun beforeHandleAwareness(payload: AwarenessHookPayload<Unit>) {
                if (ignore) {
                    payload.ignoredClientIds += setOf(7L, 8L)
                    payload.states[9] = buildJsonObject { put("name", "added") }
                }
            }
        })
        try {
            val direct = fixture.server.openDirectConnection("awareness", Unit)
            val original = AwarenessEntry(7, 1, buildJsonObject { put("name", "original") })
            direct.document.applyRemoteAwareness(AwarenessCodec.encode(listOf(original)))
            ignore = true
            val ignored = buildJsonObject { put("name", "ignored") }
            direct.document.applyRemoteAwareness(
                AwarenessCodec.encode(listOf(AwarenessEntry(7, 2, ignored), AwarenessEntry(8, 1, ignored))),
            )
            val entries = AwarenessCodec.decode(direct.document.encodeAwarenessUpdate()).associateBy { it.clientId }
            assertEquals(original, entries[7])
            assertNull(entries[8])
            assertEquals(buildJsonObject { put("name", "added") }, entries[9]?.state)
        } finally {
            fixture.server.shutdown()
        }
    }

    @Test
    fun `remote awareness crosses hooks with a redis origin and can be rewritten`() = runBlocking {
        val updated = CompletableDeferred<AwarenessUpdatePayload<Unit>>()
        lateinit var expectedDocument: ai.hocuspocus.core.HocuspocusDocument<Unit>
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun beforeHandleAwareness(payload: AwarenessHookPayload<Unit>) {
                assertSame(expectedDocument, payload.document)
                assertNull(payload.connection)
                assertEquals(TransactionOrigin.Redis, payload.transactionOrigin)
                payload.states[41] = buildJsonObject { put("name", "filtered") }
            }

            override suspend fun onAwarenessUpdate(payload: AwarenessUpdatePayload<Unit>) {
                updated.complete(payload)
            }
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                extensions = listOf(extension),
            ),
        )
        val direct = server.openDirectConnection("remote-awareness", Unit)
        expectedDocument = direct.document
        val update = AwarenessCodec.encode(
            listOf(AwarenessEntry(41, 1, buildJsonObject { put("name", "untrusted") })),
        )

        direct.document.applyRemoteAwareness(update)

        assertEquals(
            buildJsonObject { put("name", "filtered") },
            direct.document.awarenessStates().getValue(41),
        )
        val payload = withTimeout(2.seconds) { updated.await() }
        assertNull(payload.connection)
        assertEquals(TransactionOrigin.Redis, payload.transactionOrigin)
        direct.disconnect()
        server.shutdown()
    }

    @Test
    fun `remote awareness hook rejection leaves state unchanged`() = runBlocking {
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun beforeHandleAwareness(payload: AwarenessHookPayload<Unit>) {
                if (payload.transactionOrigin == TransactionOrigin.Redis) error("rejected")
            }
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                extensions = listOf(extension),
            ),
        )
        val direct = server.openDirectConnection("rejected-awareness", Unit)
        val update = AwarenessCodec.encode(
            listOf(AwarenessEntry(42, 1, buildJsonObject { put("name", "blocked") })),
        )

        assertFailsWith<IllegalStateException> {
            direct.document.applyRemoteAwareness(update)
        }
        assertTrue(direct.document.awarenessStates().isEmpty())
        direct.disconnect()
        server.shutdown()
    }

    @Test
    fun `targeted closeConnections closes only matching websocket routes`() = runBlocking {
        val connectedCount = AtomicInteger()
        val bothConnected = CompletableDeferred<Unit>()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                if (connectedCount.incrementAndGet() == 2) bothConnected.complete(Unit)
            }
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                extensions = listOf(extension),
            ),
        )
        val firstTransport = FakeTransport()
        val secondTransport = FakeTransport()
        val firstSession = server.openSession(
            firstTransport,
            HocuspocusRequest("ws://test/collab"),
            Unit,
            socketId = "socket-one",
        )
        val secondSession = server.openSession(
            secondTransport,
            HocuspocusRequest("ws://test/collab"),
            Unit,
            socketId = "socket-two",
        )
        firstSession.handleBinary(authFrame("first"))
        secondSession.handleBinary(authFrame("second"))
        assertEquals(MessageType.Auth, FrameCodec.decode(firstTransport.receive()).type)
        assertEquals(MessageType.Auth, FrameCodec.decode(secondTransport.receive()).type)
        withTimeout(2.seconds) { bothConnected.await() }
        assertTrue(server.isStarted)
        assertFalse(server.isClosed)
        assertEquals(setOf("first", "second"), server.documentNames())

        server.closeConnections("first")

        assertEquals(MessageType.Close, FrameCodec.decode(firstTransport.receive()).type)
        assertTrue(secondTransport.outgoing.tryReceive().isFailure)
        assertNull(server.document("first"))
        assertNotNull(server.document("second"))
        assertEquals(setOf("second"), server.documentNames())
        assertEquals(1, server.connectionsCount)
        assertTrue(firstTransport.isOpen)

        server.closeConnections()

        assertEquals(MessageType.Close, FrameCodec.decode(secondTransport.receive()).type)
        assertEquals(0, server.connectionsCount)
        server.shutdown()
        assertTrue(server.isClosed)
    }

    @Test
    fun `authenticates a v4 provider and synchronizes standard Yjs updates`() = runBlocking {
        val connected = CompletableDeferred<Unit>()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun onAuthenticate(payload: AuthenticatePayload<Unit>) {
                assertEquals("secret", payload.token)
                assertEquals("4.7.0", payload.attempt.providerVersion)
            }

            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                connected.complete(Unit)
            }
        }
        val fixture = server(extension)
        try {
            fixture.session.handleBinary(authFrame("doc"))
            val authResponse = FrameCodec.decode(fixture.transport.receive())
            assertEquals(MessageType.Auth, authResponse.type)
            val authReader = Lib0Reader(authResponse.payload)
            assertEquals(AuthMessageType.Authenticated.wireValue, authReader.readVarUint())
            assertEquals("read-write", authReader.readVarString())
            withTimeout(2.seconds) { connected.await() }

            val client = YDoc(clientId = 11, gc = false)
            fixture.session.handleBinary(
                FrameCodec.encode(
                    RoutingKey("doc"),
                    MessageType.Sync,
                    SyncCodec.encode(SyncMessageType.StepOne, client.encodeStateVector()),
                ),
            )
            val serverStepOne = FrameCodec.decode(fixture.transport.receive())
            val stepTwo = FrameCodec.decode(fixture.transport.receive())
            assertEquals(SyncMessageType.StepOne, SyncCodec.decode(serverStepOne.payload).type)
            assertEquals(SyncMessageType.StepTwo, SyncCodec.decode(stepTwo.payload).type)

            client.getText("body").insert(0, "hello 😀")
            fixture.session.handleBinary(
                FrameCodec.encode(
                    RoutingKey("doc"),
                    MessageType.Sync,
                    SyncCodec.encode(SyncMessageType.Update, client.encodeStateAsUpdate()),
                ),
            )
            val results = listOf(
                FrameCodec.decode(fixture.transport.receive()),
                FrameCodec.decode(fixture.transport.receive()),
            )
            assertTrue(results.any { it.type == MessageType.Sync })
            val status = results.single { it.type == MessageType.SyncStatus }
            assertEquals(1, Lib0Reader(status.payload).readVarUint())
            assertEquals(
                "hello 😀",
                textValue(assertNotNull(fixture.server.document("doc")).encodeStateAsUpdate()),
            )
        } finally {
            fixture.server.shutdown()
        }
    }

    @Test
    fun `acknowledges an update only after its change hooks finish when configured`() = runBlocking {
        val connected = CompletableDeferred<Unit>()
        val changes = Channel<CompletableDeferred<Unit>>(Channel.UNLIMITED)
        val releases = java.util.concurrent.ConcurrentLinkedQueue<CompletableDeferred<Unit>>()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                connected.complete(Unit)
            }

            override suspend fun onChange(payload: ChangePayload<Unit>) {
                val release = CompletableDeferred<Unit>()
                releases += release
                changes.send(release)
                release.await()
            }
        }
        val fixture = server(extension, acknowledgeAfterChangeHooks = true)
        try {
            fixture.session.handleBinary(authFrame("durable"))
            fixture.transport.receive()
            withTimeout(2.seconds) { connected.await() }
            val client = YDoc(clientId = 13, gc = false)
            suspend fun sendEdit(text: String): CompletableDeferred<Unit> {
                val before = client.encodeStateVector()
                client.getText("body").insert(0, text)
                fixture.session.handleBinary(
                    FrameCodec.encode(
                        RoutingKey("durable"),
                        MessageType.Sync,
                        SyncCodec.encode(SyncMessageType.Update, client.encodeStateAsUpdate(before)),
                    ),
                )
                return withTimeout(2.seconds) { changes.receive() }
            }
            suspend fun nextSyncStatus(): Int? =
                withTimeoutOrNull(500.milliseconds) { fixture.transport.syncStatus() }

            val saved = sendEdit("saved")
            assertNull(nextSyncStatus(), "acknowledged before onChange finished")
            saved.complete(Unit)
            assertEquals(1, nextSyncStatus())

            val failed = sendEdit("lost ")
            assertNull(nextSyncStatus(), "acknowledged before onChange finished")
            failed.completeExceptionally(IllegalStateException("store failed"))
            assertEquals(0, nextSyncStatus())
        } finally {
            releases.forEach { it.complete(Unit) }
            fixture.server.shutdown()
        }
    }

    @Test
    fun `failed change hooks retry from the failed extension before acknowledging duplicate updates`() = runBlocking {
        val calls = AtomicInteger()
        val delivered = mutableListOf<ChangePayload<Unit>>()
        val retry = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val first = object : HocuspocusExtension<Unit> {
            override suspend fun onChange(payload: ChangePayload<Unit>) {
                calls.incrementAndGet()
            }
        }
        val second = object : HocuspocusExtension<Unit> {
            override suspend fun onChange(payload: ChangePayload<Unit>) {
                delivered += payload
                if (delivered.size == 1) error("write failed")
                retry.complete(Unit)
                release.await()
            }
        }
        val transport = FakeTransport()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                extensions = listOf(first, second),
                acknowledgeAfterChangeHooks = true,
                onError = {},
            ),
        )
        val client = YDoc(clientId = 13, gc = false)
        try {
            val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)
            session.handleBinary(authFrame("retry"))
            client.getText("body").insert(0, "saved once")
            val bytes = client.encodeStateAsUpdate()
            val edit = FrameCodec.encodeSync(RoutingKey("retry"), SyncMessageType.Update, bytes)
            session.handleBinary(edit)
            assertEquals(0, transport.syncStatus())
            session.handleBinary(edit)
            withTimeout(2.seconds) { retry.await() }
            // A reconnect can send an empty diff while the original delta is still being stored.
            session.handleBinary(FrameCodec.encodeSync(RoutingKey("retry"), SyncMessageType.StepTwo, byteArrayOf(0, 0)))
            assertNull(withTimeoutOrNull(150.milliseconds) { transport.syncStatus() })
            release.complete(Unit)
            assertEquals(1, transport.syncStatus())
            assertEquals(1, transport.syncStatus())
            session.handleBinary(edit)
            assertEquals(1, transport.syncStatus())
            assertEquals(1, calls.get())
            assertEquals(2, delivered.size)
            assertContentEquals(delivered.first().update, delivered.last().update)
            assertSame(delivered.first().connection, delivered.last().connection)
            assertEquals(setOf("body"), delivered.last().changedRootNames)
        } finally {
            release.complete(Unit)
            client.destroy()
            server.shutdown()
        }
    }

    @Test
    fun `hook timeout replies unsaved and a later sync step two retries the original change`() = runBlocking {
        val calls = AtomicInteger()
        val fixture = server(
            object : HocuspocusExtension<Unit> {
                override suspend fun onChange(payload: ChangePayload<Unit>) {
                    if (calls.incrementAndGet() == 1) withTimeout(20.milliseconds) { delay(1.seconds) }
                }
            },
            acknowledgeAfterChangeHooks = true,
        )
        val client = YDoc(clientId = 13, gc = false)
        try {
            fixture.session.handleBinary(authFrame("timeout"))
            client.getText("body").insert(0, "saved on retry")
            val key = RoutingKey("timeout")
            val edit = FrameCodec.encodeSync(key, SyncMessageType.Update, client.encodeStateAsUpdate())
            fixture.session.handleBinary(edit)
            assertEquals(0, fixture.transport.syncStatus())
            fixture.session.handleBinary(FrameCodec.encodeSync(key, SyncMessageType.StepTwo, byteArrayOf(0, 0)))
            assertEquals(1, fixture.transport.syncStatus())
            assertEquals(2, calls.get())
        } finally {
            client.destroy()
            fixture.server.shutdown()
        }
    }

    @Test
    fun `exhausted change retry capacity never acknowledges an unstored update`() = runBlocking {
        val started = Channel<Unit>(Channel.UNLIMITED)
        val release = CompletableDeferred<Unit>()
        val transport = FakeTransport()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                acknowledgeAfterChangeHooks = true,
                maxEstablishedQueueMessages = 1,
                extensions = listOf(object : HocuspocusExtension<Unit> {
                    override suspend fun onChange(payload: ChangePayload<Unit>) {
                        started.send(Unit)
                        release.await()
                        error("storage unavailable")
                    }
                }),
                onError = {},
            ),
        )
        val client = YDoc(clientId = 14, gc = false)
        try {
            val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)
            session.handleBinary(authFrame("limit"))
            val key = RoutingKey("limit")
            repeat(2) {
                val before = client.encodeStateVector()
                client.getText("body").insert(0, "a")
                val edit = FrameCodec.encodeSync(key, SyncMessageType.Update, client.encodeStateAsUpdate(before))
                session.handleBinary(edit)
                withTimeout(2.seconds) { started.receive() }
            }
            release.complete(Unit)
            repeat(2) { assertEquals(0, transport.syncStatus()) }
            session.handleBinary(FrameCodec.encodeSync(key, SyncMessageType.StepTwo, byteArrayOf(0, 0)))
            assertEquals(0, transport.syncStatus())
            assertTrue(started.tryReceive().isFailure)
        } finally {
            release.complete(Unit)
            client.destroy()
            server.shutdown()
        }
    }

    @Test
    fun `enforces readonly updates while acknowledging already-known sync step two`() = runBlocking {
        val connected = CompletableDeferred<Unit>()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun onAuthenticate(payload: AuthenticatePayload<Unit>) {
                payload.attempt.connectionConfiguration.readOnly = true
            }

            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                connected.complete(Unit)
            }
        }
        val fixture = server(extension)
        try {
            fixture.session.handleBinary(authFrame("readonly"))
            fixture.transport.receive()
            withTimeout(2.seconds) { connected.await() }
            val client = YDoc(clientId = 12)
            client.getText("body").insert(0, "must not persist")
            fixture.session.handleBinary(
                FrameCodec.encode(
                    RoutingKey("readonly"),
                    MessageType.Sync,
                    SyncCodec.encode(SyncMessageType.Update, client.encodeStateAsUpdate()),
                ),
            )

            val status = FrameCodec.decode(fixture.transport.receive())
            assertEquals(MessageType.SyncStatus, status.type)
            assertEquals(0, Lib0Reader(status.payload).readVarUint())
            val serverDoc = assertNotNull(fixture.server.document("readonly"))
            assertEquals("", textValue(serverDoc.encodeStateAsUpdate()))
        } finally {
            fixture.server.shutdown()
        }
    }

    @Test
    fun `rewrites and broadcasts awareness through the suspending hook chain`() = runBlocking {
        val connected = CompletableDeferred<Unit>()
        val awarenessSeen = CompletableDeferred<AwarenessUpdatePayload<Unit>>()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                connected.complete(Unit)
            }

            override suspend fun beforeHandleAwareness(payload: AwarenessHookPayload<Unit>) {
                payload.states[77] = buildJsonObject { put("name", "server-approved") }
            }

            override suspend fun onAwarenessUpdate(payload: AwarenessUpdatePayload<Unit>) {
                awarenessSeen.complete(payload)
            }
        }
        val fixture = server(extension)
        try {
            fixture.session.handleBinary(authFrame("aware"))
            fixture.transport.receive()
            withTimeout(2.seconds) { connected.await() }
            val incoming = AwarenessCodec.encode(
                listOf(AwarenessEntry(77, 1, buildJsonObject { put("name", "spoofed") })),
            )
            fixture.session.handleBinary(
                FrameCodec.encode(
                    RoutingKey("aware"),
                    MessageType.Awareness,
                    Lib0Writer().writeVarByteArray(incoming).toByteArray(),
                ),
            )

            val broadcast = FrameCodec.decode(fixture.transport.receive())
            assertEquals(MessageType.Awareness, broadcast.type)
            val awarenessBytes = Lib0Reader(broadcast.payload).readVarByteArray()
            val state = AwarenessCodec.decode(awarenessBytes).single().state as JsonObject
            assertEquals("server-approved", state["name"]?.toString()?.trim('"'))
            assertEquals(listOf(77L), withTimeout(2.seconds) { awarenessSeen.await() }.change.added)
            val document = assertNotNull(fixture.server.document("aware"))
            assertTrue(document.hasAwarenessStates())
            assertEquals(setOf(77L), document.getClients(document.connections().single()))
        } finally {
            fixture.server.shutdown()
        }
    }

    @Test
    fun `accepts provider version on v4 token refresh responses`() = runBlocking {
        val tokenSeen = CompletableDeferred<String>()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                payload.connection.requestToken()
            }

            override suspend fun onTokenSync(payload: TokenSyncPayload<Unit>) {
                tokenSeen.complete(payload.token)
            }
        }
        val fixture = server(extension)
        try {
            fixture.session.handleBinary(authFrame("token-sync"))
            fixture.transport.receive()
            val request = FrameCodec.decode(fixture.transport.receive())
            assertEquals(MessageType.Auth, request.type)
            assertEquals(AuthMessageType.Token.wireValue, Lib0Reader(request.payload).readVarUint())

            fixture.session.handleBinary(
                FrameCodec.encode(
                    RoutingKey("token-sync"),
                    MessageType.Auth,
                    AuthenticationCodec.encodeClient(ClientAuthentication("refreshed", "4.7.0")),
                ),
            )
            assertEquals("refreshed", withTimeout(2.seconds) { tokenSeen.await() })
        } finally {
            fixture.server.shutdown()
        }
    }

    @Test
    fun `bounds messages queued before authentication`() = runBlocking {
        val transport = FakeTransport()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                maxUnauthenticatedQueueMessages = 1,
            ),
        )
        val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)
        val frame = FrameCodec.encode(
            RoutingKey("pending"),
            MessageType.Stateless,
            Lib0Writer().writeVarString("queued").toByteArray(),
        )

        session.handleBinary(frame)
        session.handleBinary(frame)

        val close = withTimeout(2.seconds) { transport.closed.receive() }
        assertEquals(4205, close.code)
        assertFalse(transport.isOpen)
        server.shutdown()
    }

    @Test
    fun `rejects websocket authentication by default when no authenticator is configured`() = runBlocking {
        val transport = FakeTransport()
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(documentFactory = YksDocumentFactory()),
        )
        val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)

        session.handleBinary(authFrame("secure-default"))

        val response = FrameCodec.decode(transport.receive())
        assertEquals(MessageType.Auth, response.type)
        val reader = Lib0Reader(response.payload)
        assertEquals(AuthMessageType.PermissionDenied.wireValue, reader.readVarUint())
        assertTrue(reader.readVarString().isNotBlank())
        assertEquals(0, server.connectionsCount)
        server.shutdown()
    }

    @Test
    fun `bounds total established routes on one physical socket`() = runBlocking {
        val transport = FakeTransport()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                maxDocumentsPerSocket = 1,
            ),
        )
        val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)
        session.handleBinary(authFrame("one"))
        transport.receive()
        withTimeout(2.seconds) {
            while (server.connectionsCount != 1) delay(5.milliseconds)
        }

        session.handleBinary(authFrame("two"))

        assertEquals(4205, withTimeout(2.seconds) { transport.closed.receive() }.code)
        assertFalse(transport.isOpen)
        server.shutdown()
    }

    @Test
    fun `bounds awareness identities owned by one connection`() = runBlocking {
        val transport = FakeTransport()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                maxAwarenessClientsPerConnection = 1,
            ),
        )
        val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)
        session.handleBinary(authFrame("awareness-limit"))
        transport.receive()
        withTimeout(2.seconds) {
            while (server.connectionsCount != 1) delay(5.milliseconds)
        }
        val state = buildJsonObject { put("name", "client") }
        val update = AwarenessCodec.encode(
            listOf(AwarenessEntry(1, 1, state), AwarenessEntry(2, 1, state)),
        )

        session.handleBinary(
            FrameCodec.encode(
                RoutingKey("awareness-limit"),
                MessageType.Awareness,
                Lib0Writer().writeVarByteArray(update).toByteArray(),
            ),
        )

        assertEquals(MessageType.Close, FrameCodec.decode(transport.receive()).type)
        server.shutdown()
    }

    @Test
    fun `bounds established document queues by bytes`() = runBlocking {
        val transport = FakeTransport()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                maxEstablishedQueueSize = 1,
            ),
        )
        val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)
        session.handleBinary(authFrame("bounded-established"))
        transport.receive()

        session.handleBinary(FrameCodec.encode(RoutingKey("bounded-established"), MessageType.QueryAwareness))

        val close = FrameCodec.decode(transport.receive())
        assertEquals(MessageType.Close, close.type)
        assertEquals(0, server.connectionsCount)
        server.shutdown()
    }

    @Test
    fun `loads a shared document once across concurrent socket authentication`() = runBlocking {
        val loadCount = AtomicInteger()
        val connectedCount = AtomicInteger()
        val bothConnected = CompletableDeferred<Unit>()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun onLoadDocument(payload: DocumentHookPayload<Unit>): ByteArray? {
                loadCount.incrementAndGet()
                delay(100.milliseconds)
                return null
            }

            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                if (connectedCount.incrementAndGet() == 2) bothConnected.complete(Unit)
            }
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                extensions = listOf(extension),
            ),
        )
        val firstTransport = FakeTransport()
        val secondTransport = FakeTransport()
        val first = server.openSession(firstTransport, HocuspocusRequest("ws://test"), Unit)
        val second = server.openSession(secondTransport, HocuspocusRequest("ws://test"), Unit)
        assertEquals(0, server.connectionsCount)

        first.handleBinary(authFrame("shared"))
        second.handleBinary(authFrame("shared"))
        firstTransport.receive()
        secondTransport.receive()
        withTimeout(2.seconds) { bothConnected.await() }

        assertEquals(1, loadCount.get())
        assertEquals(1, server.documentsCount)
        assertEquals(2, server.connectionsCount)
        server.shutdown()
    }

    @Test
    fun `afterHandleMessage failure is reported without closing the connection`() = runBlocking {
        val connected = CompletableDeferred<Unit>()
        val reported = CompletableDeferred<Throwable>()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                connected.complete(Unit)
            }

            override suspend fun afterHandleMessage(payload: MessageHookPayload<Unit>) {
                error("after hook failed")
            }
        }
        val transport = FakeTransport()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                extensions = listOf(extension),
                onError = { reported.complete(it) },
            ),
        )
        val session = server.openSession(transport, HocuspocusRequest("ws://test"), Unit)
        session.handleBinary(authFrame("after-hook"))
        transport.receive()
        withTimeout(2.seconds) { connected.await() }

        session.handleBinary(FrameCodec.encode(RoutingKey("after-hook"), MessageType.QueryAwareness))
        assertEquals(MessageType.Awareness, FrameCodec.decode(transport.receive()).type)
        assertEquals("after hook failed", withTimeout(2.seconds) { reported.await() }.message)
        assertTrue(transport.isOpen)
        server.shutdown()
    }

    @Test
    fun `authentication timeout closes an idle unauthenticated socket`() = runBlocking {
        val transport = FakeTransport()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                timeout = 50.milliseconds,
            ),
        )
        server.openSession(transport, HocuspocusRequest("ws://test"), Unit)

        assertEquals(4408, withTimeout(2.seconds) { transport.closed.receive() }.code)
        assertFalse(transport.isOpen)
        server.shutdown()
    }

    @Test
    fun `idle timeout remains active after authentication`() = runBlocking {
        val transport = FakeTransport()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                timeout = 50.milliseconds,
            ),
        )
        val session = server.openSession(transport, HocuspocusRequest("ws://test"), Unit)
        session.handleBinary(authFrame("idle"))
        transport.receive()

        assertEquals(4408, withTimeout(2.seconds) { transport.closed.receive() }.code)
        assertFalse(transport.isOpen)
        server.shutdown()
    }

    @Test
    fun `socket close waits for queued document messages before disconnect`() = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val stored = CompletableDeferred<String>()
        val updateCount = AtomicInteger()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun beforeSync(payload: ai.hocuspocus.core.SyncHookPayload<Unit>) {
                if (payload.type == SyncMessageType.Update && updateCount.incrementAndGet() == 1) {
                    entered.complete(Unit)
                    release.await()
                }
            }

            override suspend fun onStoreDocument(payload: StorePayload<Unit>) {
                stored.complete(textValue(payload.document.encodeStateAsUpdate()))
            }
        }
        val fixture = server(extension)
        try {
            fixture.session.handleBinary(authFrame("ordered-close"))
            fixture.transport.receive()
            val client = YDoc(clientId = 99)
            client.getText("body").insert(0, "a")
            val firstUpdate = client.encodeStateAsUpdate()
            val firstStateVector = client.encodeStateVector()
            fixture.session.handleBinary(
                FrameCodec.encode(
                    RoutingKey("ordered-close"),
                    MessageType.Sync,
                    SyncCodec.encode(SyncMessageType.Update, firstUpdate),
                ),
            )
            withTimeout(2.seconds) { entered.await() }
            client.getText("body").insert(1, "b")
            fixture.session.handleBinary(
                FrameCodec.encode(
                    RoutingKey("ordered-close"),
                    MessageType.Sync,
                    SyncCodec.encode(
                        SyncMessageType.Update,
                        client.encodeStateAsUpdate(firstStateVector),
                    ),
                ),
            )

            val closing = async { fixture.session.close() }
            delay(25.milliseconds)
            assertFalse(closing.isCompleted)
            release.complete(Unit)
            withTimeout(2.seconds) { closing.await() }

            assertEquals("ab", withTimeout(2.seconds) { stored.await() })
            assertEquals(2, updateCount.get())
            assertNull(fixture.server.document("ordered-close"))
        } finally {
            fixture.server.shutdown()
        }
    }

    @Test
    fun `batches update broadcasts while change hooks remain per transaction`() = runBlocking {
        val connected = CompletableDeferred<Unit>()
        val changes = AtomicInteger()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                connected.complete(Unit)
            }

            override suspend fun onChange(payload: ChangePayload<Unit>) {
                changes.incrementAndGet()
            }
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                extensions = listOf(extension),
                flushDelay = 1.seconds,
            ),
        )
        val transport = FakeTransport()
        val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)
        session.handleBinary(authFrame("batch-updates"))
        transport.receive()
        withTimeout(2.seconds) { connected.await() }
        val direct = server.openDirectConnection("batch-updates", Unit)

        direct.transactYks { it.getMap("values").set("a", 1) }
        direct.transactYks { it.getMap("values").set("b", 2) }
        direct.transactYks { it.getMap("values").set("c", 3) }

        withTimeout(2.seconds) {
            while (changes.get() != 3) delay(1.milliseconds)
        }
        assertTrue(transport.outgoing.tryReceive().isFailure)
        direct.document.flush()
        val frame = FrameCodec.decode(transport.receive())
        assertEquals(MessageType.Sync, frame.type)
        val sync = SyncCodec.decode(frame.payload)
        assertEquals(SyncMessageType.Update, sync.type)
        val client = YDoc(clientId = 800)
        client.applyUpdate(sync.updateOrStateVector)
        assertEquals(1L, client.getMap("values").get("a"))
        assertEquals(2L, client.getMap("values").get("b"))
        assertEquals(3L, client.getMap("values").get("c"))
        delay(25.milliseconds)
        assertTrue(transport.outgoing.tryReceive().isFailure)

        client.destroy()
        direct.disconnect()
        server.shutdown()
    }

    @Test
    fun `change payload reports numeric root for nested xml edits`() = runBlocking {
        val changedRoots = Channel<Set<String>>(Channel.UNLIMITED)
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                extensions = listOf(
                    object : HocuspocusExtension<Unit> {
                        override suspend fun onChange(payload: ChangePayload<Unit>) {
                            changedRoots.send(payload.changedRootNames)
                        }
                    },
                ),
            ),
        )
        val direct = server.openDirectConnection("numeric-root", Unit)

        direct.transactYks { document ->
            document.getXmlFragment("9253").push(
                YXmlElementType("paragraph").also { paragraph ->
                    paragraph.push(YXmlTextType().also { text -> text.insert(0, "before") })
                },
            )
        }
        assertEquals(setOf("9253"), withTimeout(2.seconds) { changedRoots.receive() })

        direct.transactYks { document ->
            val paragraph = document.getXmlFragment("9253").getType(0) as YXmlElementType
            val text = paragraph.getType(0) as YXmlTextType
            text.insert(text.length, " after")
        }
        assertEquals(setOf("9253"), withTimeout(2.seconds) { changedRoots.receive() })

        direct.disconnect()
        server.shutdown()
    }

    @Test
    fun `store waits for the matching change hook generation`() = runBlocking {
        val changeStarted = CompletableDeferred<Unit>()
        val releaseChange = CompletableDeferred<Unit>()
        val stored = CompletableDeferred<Unit>()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun onChange(payload: ChangePayload<Unit>) {
                changeStarted.complete(Unit)
                releaseChange.await()
            }

            override suspend fun onStoreDocument(payload: StorePayload<Unit>) {
                stored.complete(Unit)
            }
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                extensions = listOf(extension),
                debounce = ZERO,
                maxDebounce = ZERO,
            ),
        )
        val direct = server.openDirectConnection("ordered-change-store", Unit)
        try {
            direct.transactYks { document -> document.getText("body").insert(0, "value") }
            withTimeout(2.seconds) { changeStarted.await() }

            delay(25.milliseconds)
            assertFalse(stored.isCompleted)

            releaseChange.complete(Unit)
            withTimeout(2.seconds) { stored.await() }
        } finally {
            releaseChange.complete(Unit)
            direct.disconnect()
            server.shutdown()
        }
    }

    @Test
    fun `batches by default at the next scheduler turn and flush is idempotent`() = runBlocking {
        val connected = CompletableDeferred<Unit>()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                connected.complete(Unit)
            }
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                extensions = listOf(extension),
            ),
            parentScope = this,
        )
        assertEquals(ZERO, server.configuration.flushDelay)
        val transport = FakeTransport()
        val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)
        session.handleBinary(authFrame("default-batch"))
        transport.receive()
        withTimeout(2.seconds) { connected.await() }
        val direct = server.openDirectConnection("default-batch", Unit)

        direct.document.flush().flush()
        assertTrue(transport.outgoing.tryReceive().isFailure)
        direct.transactYks { it.getMap("values").set("a", 1) }
        direct.transactYks { it.getMap("values").set("b", 2) }
        assertTrue(transport.outgoing.tryReceive().isFailure)

        yield()
        val update = SyncCodec.decode(FrameCodec.decode(transport.receive()).payload).updateOrStateVector
        val client = YDoc(clientId = 801)
        client.applyUpdate(update)
        assertEquals(1L, client.getMap("values").get("a"))
        assertEquals(2L, client.getMap("values").get("b"))
        client.destroy()
        direct.disconnect()
        server.shutdown()
    }

    @Test
    fun `disabled batching sends one update message per change`() = runBlocking {
        val connected = CompletableDeferred<Unit>()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                connected.complete(Unit)
            }
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                extensions = listOf(extension),
                flushDelay = null,
            ),
        )
        val transport = FakeTransport()
        val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)
        session.handleBinary(authFrame("unbatched"))
        transport.receive()
        withTimeout(2.seconds) { connected.await() }
        val direct = server.openDirectConnection("unbatched", Unit)

        direct.transactYks { it.getMap("values").set("a", 1) }
        direct.transactYks { it.getMap("values").set("b", 2) }
        direct.transactYks { it.getMap("values").set("c", 3) }

        val client = YDoc(clientId = 802)
        repeat(3) {
            val frame = FrameCodec.decode(transport.receive())
            assertEquals(SyncMessageType.Update, SyncCodec.decode(frame.payload).type)
            client.applyUpdate(SyncCodec.decode(frame.payload).updateOrStateVector)
        }
        assertEquals(1L, client.getMap("values").get("a"))
        assertEquals(2L, client.getMap("values").get("b"))
        assertEquals(3L, client.getMap("values").get("c"))
        assertTrue(transport.outgoing.tryReceive().isFailure)
        client.destroy()
        direct.disconnect()
        server.shutdown()
    }

    @Test
    fun `flush threshold sends pending updates immediately`() = runBlocking {
        val connected = CompletableDeferred<Unit>()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                connected.complete(Unit)
            }
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                extensions = listOf(extension),
                flushMaxBytes = 1,
            ),
        )
        val transport = FakeTransport()
        val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)
        session.handleBinary(authFrame("flush-threshold"))
        transport.receive()
        withTimeout(2.seconds) { connected.await() }
        val direct = server.openDirectConnection("flush-threshold", Unit)

        direct.transactYks { it.getMap("values").set("a", 1) }
        direct.transactYks { it.getMap("values").set("b", 2) }

        assertEquals(SyncMessageType.Update, SyncCodec.decode(FrameCodec.decode(transport.receive()).payload).type)
        assertEquals(SyncMessageType.Update, SyncCodec.decode(FrameCodec.decode(transport.receive()).payload).type)
        direct.disconnect()
        server.shutdown()
    }

    @Test
    fun `batches awareness to the latest state until an explicit flush`() = runBlocking {
        val connected = CompletableDeferred<Unit>()
        val awarenessHooks = AtomicInteger()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                connected.complete(Unit)
            }

            override suspend fun onAwarenessUpdate(payload: AwarenessUpdatePayload<Unit>) {
                awarenessHooks.incrementAndGet()
            }
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                extensions = listOf(extension),
                flushDelay = 1.seconds,
            ),
        )
        val transport = FakeTransport()
        val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)
        session.handleBinary(authFrame("batch-awareness"))
        transport.receive()
        withTimeout(2.seconds) { connected.await() }
        val document = assertNotNull(server.document("batch-awareness"))

        repeat(3) { index ->
            document.applyRemoteAwareness(
                AwarenessCodec.encode(
                    listOf(AwarenessEntry(77, (index + 1).toLong(), buildJsonObject { put("cursor", index + 1) })),
                ),
            )
        }
        withTimeout(2.seconds) {
            while (awarenessHooks.get() != 3) delay(1.milliseconds)
        }
        assertTrue(transport.outgoing.tryReceive().isFailure)

        document.flush()
        val frame = FrameCodec.decode(transport.receive())
        assertEquals(MessageType.Awareness, frame.type)
        val states = AwarenessCodec.decode(Lib0Reader(frame.payload).readVarByteArray())
        val state = states.single().state as JsonObject
        assertEquals("3", state["cursor"].toString())
        assertTrue(transport.outgoing.tryReceive().isFailure)
        server.shutdown()
    }

    @Test
    fun `awareness re-added after a tombstone remains owned and is removed on disconnect`() = runBlocking {
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                flushDelay = null,
            ),
        )
        val transport = FakeTransport()
        val session = server.openSession(
            transport,
            HocuspocusRequest("ws://test/collab"),
            Unit,
            "awareness-owner",
        )
        session.handleBinary(authFrame("awareness-resurrection"))
        transport.receive()
        withTimeout(2.seconds) {
            while (server.document("awareness-resurrection")?.connectionsCount != 1) yield()
        }
        val document = checkNotNull(server.document("awareness-resurrection"))
        val connection = document.connections().single()
        val direct = server.openDirectConnection("awareness-resurrection", Unit)

        suspend fun sendAwareness(entry: AwarenessEntry) {
            session.handleBinary(
                FrameCodec.encode(
                    RoutingKey("awareness-resurrection"),
                    MessageType.Awareness,
                    Lib0Writer()
                        .writeVarByteArray(AwarenessCodec.encode(listOf(entry)))
                        .toByteArray(),
                ),
            )
            transport.receive()
        }

        sendAwareness(AwarenessEntry(77, 1, buildJsonObject { put("name", "first") }))
        sendAwareness(AwarenessEntry(77, 2, null))
        sendAwareness(AwarenessEntry(77, 3, buildJsonObject { put("name", "again") }))

        assertEquals(setOf(77L), document.getClients(connection))
        assertTrue(77L in document.awarenessStates())
        session.close()
        assertTrue(document.awarenessStates().isEmpty())

        direct.disconnect()
        server.shutdown()
    }

    @Test
    fun `broadcasts share buffers by address across update awareness stateless and filters`() = runBlocking {
        val connectedCount = AtomicInteger()
        val allConnected = CompletableDeferred<Unit>()
        val extension = object : HocuspocusExtension<Unit> {
            override suspend fun connected(payload: ConnectedPayload<Unit>) {
                if (connectedCount.incrementAndGet() == 4) allConnected.complete(Unit)
            }
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                extensions = listOf(extension),
                flushDelay = null,
            ),
        )
        val firstTransport = FakeTransport()
        val secondTransport = FakeTransport()
        val thirdTransport = FakeTransport()
        val fourthTransport = FakeTransport()
        val first = server.openSession(firstTransport, HocuspocusRequest("ws://test/collab"), Unit, "one")
        val second = server.openSession(secondTransport, HocuspocusRequest("ws://test/collab"), Unit, "two")
        val third = server.openSession(thirdTransport, HocuspocusRequest("ws://test/collab"), Unit, "three")
        val fourth = server.openSession(fourthTransport, HocuspocusRequest("ws://test/collab"), Unit, "four")
        val legacy = RoutingKey("shared-buffer")
        val sessionA = RoutingKey("shared-buffer", "session-a")
        val sessionB = RoutingKey("shared-buffer", "session-b")
        first.handleBinary(authFrame(legacy))
        second.handleBinary(authFrame(sessionA))
        third.handleBinary(authFrame(sessionA))
        fourth.handleBinary(authFrame(sessionB))
        firstTransport.receive()
        secondTransport.receive()
        thirdTransport.receive()
        fourthTransport.receive()
        withTimeout(2.seconds) { allConnected.await() }
        val direct = server.openDirectConnection("shared-buffer", Unit)

        direct.transactYks { it.getText("body").insert(0, "shared") }

        val updateFrames = listOf(
            firstTransport.receive(),
            secondTransport.receive(),
            thirdTransport.receive(),
            fourthTransport.receive(),
        )
        assertSame(updateFrames[1], updateFrames[2])
        assertTrue(updateFrames[0] !== updateFrames[1])
        assertTrue(updateFrames[1] !== updateFrames[3])
        assertEquals(
            listOf(legacy, sessionA, sessionA, sessionB),
            updateFrames.map {
                FrameCodec.decode(it).routingKey
            },
        )

        direct.document.applyRemoteAwareness(
            AwarenessCodec.encode(
                listOf(AwarenessEntry(88, 1, buildJsonObject { put("cursor", 1) })),
            ),
        )
        val awarenessFrames = listOf(
            firstTransport.receive(),
            secondTransport.receive(),
            thirdTransport.receive(),
            fourthTransport.receive(),
        )
        assertSame(awarenessFrames[1], awarenessFrames[2])
        assertEquals(
            listOf(legacy, sessionA, sessionA, sessionB),
            awarenessFrames.map { FrameCodec.decode(it).routingKey },
        )

        val skipped = checkNotNull(server.document("shared-buffer"))
            .connections()
            .single { it.routingKey == sessionB }
        direct.document.broadcastStateless("filtered") { it !== skipped }
        val statelessFrames = listOf(
            firstTransport.receive(),
            secondTransport.receive(),
            thirdTransport.receive(),
        )
        assertSame(statelessFrames[1], statelessFrames[2])
        assertEquals(
            listOf(legacy, sessionA, sessionA),
            statelessFrames.map { FrameCodec.decode(it).routingKey },
        )
        assertTrue(fourthTransport.outgoing.tryReceive().isFailure)
        direct.disconnect()
        server.shutdown()
    }

    @Test
    fun `shutdown cancels only the server child scope`(): Unit = runBlocking {
        val parent = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(documentFactory = YksDocumentFactory()),
            parentScope = parent,
        )
        server.start()

        server.shutdown()

        assertTrue(parent.isActive)
        parent.coroutineContext[kotlinx.coroutines.Job]?.cancel()
    }

    private suspend fun server(
        extension: HocuspocusExtension<Unit>,
        acknowledgeAfterChangeHooks: Boolean = false,
    ): Fixture {
        val transport = FakeTransport()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                authenticator = testAuthenticator,
                extensions = listOf(extension),
                acknowledgeAfterChangeHooks = acknowledgeAfterChangeHooks,
            ),
        )
        val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)
        return Fixture(server, session, transport)
    }

    private fun authFrame(documentName: String): ByteArray = authFrame(RoutingKey(documentName))

    private fun authFrame(routingKey: RoutingKey): ByteArray = FrameCodec.encode(
        routingKey,
        MessageType.Auth,
        AuthenticationCodec.encodeClient(ClientAuthentication("secret", "4.7.0")),
    )

    private val testAuthenticator: HocuspocusAuthenticator<Unit> = HocuspocusAuthenticator { payload ->
        if (payload.token != "secret") {
            throw ai.hocuspocus.core.HocuspocusAuthenticationException()
        }
    }

    private fun textValue(update: ByteArray): String {
        val document = YDoc()
        return try {
            document.applyUpdate(update)
            document.getText("body").toString()
        } finally {
            document.destroy()
        }
    }

    private data class Fixture(
        val server: HocuspocusServer<Unit>,
        val session: ClientSession<Unit>,
        val transport: FakeTransport,
    )

    private class FakeTransport : SocketTransport {
        private val open = AtomicBoolean(true)
        val outgoing = Channel<ByteArray>(Channel.UNLIMITED)
        val closed = Channel<CloseEvent>(Channel.UNLIMITED)

        override val isOpen: Boolean
            get() = open.get()

        override fun send(bytes: ByteArray): Boolean = open.get() && outgoing.trySend(bytes).isSuccess

        override fun close(code: Int, reason: String) {
            if (open.compareAndSet(true, false)) closed.trySend(CloseEvent(code, reason))
        }

        suspend fun receive(): ByteArray = withTimeout(2.seconds) { outgoing.receive() }

        suspend fun syncStatus(): Int = withTimeout(2.seconds) {
            var frame = FrameCodec.decode(outgoing.receive())
            while (frame.type != MessageType.SyncStatus) frame = FrameCodec.decode(outgoing.receive())
            Lib0Reader(frame.payload).readVarUint().toInt()
        }
    }
}
