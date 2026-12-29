package ai.hocuspocus.core

import ai.hocuspocus.protocol.AwarenessEntry
import ai.hocuspocus.protocol.FrameCodec
import ai.hocuspocus.protocol.MessageType
import ai.hocuspocus.protocol.RoutingKey
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.JsonPrimitive
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.coroutines.CoroutineContext
import kotlin.reflect.KClass
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class HocuspocusServerSemanticsTest {
    @Test
    fun `awareness hooks see only inbound clients and can veto removal without advancing clocks`() = runBlocking {
        var vetoRemoval = true
        val seenStates = mutableListOf<Set<Long>>()
        val seenRemovals = mutableListOf<Set<Long>>()
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(
                documentFactory = fakeDocumentFactory(),
                extensions = listOf(object : HocuspocusExtension<Unit> {
                    override suspend fun beforeHandleAwareness(payload: AwarenessHookPayload<Unit>) {
                        seenStates += payload.states.keys.toSet()
                        seenRemovals += payload.removedClients.toSet()
                        if (vetoRemoval) payload.removedClients.remove(42)
                    }
                }),
            ),
        )
        val document = HocuspocusDocument(server, "removal-hooks", FakeCrdtDocument())
        try {
            document.applyAwareness(
                null,
                listOf(AwarenessEntry(42, 1, JsonPrimitive("online"))),
                TransactionOrigin.Redis,
            )
            document.applyAwareness(null, listOf(AwarenessEntry(42, 2, null)), TransactionOrigin.Redis)
            assertEquals(mapOf(42L to JsonPrimitive("online")), document.awarenessStates())
            vetoRemoval = false
            document.applyAwareness(null, listOf(AwarenessEntry(42, 2, null)), TransactionOrigin.Redis)
            assertEquals(emptyMap(), document.awarenessStates())
            assertEquals(listOf(setOf(42L), emptySet(), emptySet()), seenStates)
            assertEquals(listOf(emptySet(), setOf(42L), setOf(42L)), seenRemovals)
        } finally {
            document.destroy()
            server.shutdown()
        }
    }

    @Test
    fun `stalled awareness removal reports a timeout and permits cleanup`() = runBlocking {
        val failures = mutableListOf<Throwable>()
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(
                documentFactory = fakeDocumentFactory(),
                timeout = 50.milliseconds,
                onError = { failures += it },
            ),
        )
        val document = HocuspocusDocument(server, "stalled", FakeCrdtDocument())
        val stalled = CompletableDeferred<Unit>()
        try {
            document.trackAwarenessRemoval(stalled)
            assertTrue(document.beginUnload(force = false))
            withTimeout(2.seconds) { document.destroy() }
            assertTrue(document.isDestroyed)
            assertEquals("Timed out draining awareness removals for stalled", failures.single().message)
        } finally {
            stalled.complete(Unit)
            document.destroy()
            server.shutdown()
        }
    }

    @Test
    fun `failed load hooks close unpublished documents and allow a fresh retry`() = runBlocking {
        for (failAfterLoad in listOf(false, true)) {
            val engines = mutableListOf<FakeCrdtDocument>()
            var rejectLoad = true
            val server = HocuspocusServer(
                HocuspocusConfiguration(
                    documentFactory = CrdtDocumentFactory {
                        FakeCrdtDocument().also(engines::add)
                    },
                    extensions = listOf(
                        object : HocuspocusExtension<Unit> {
                            override suspend fun onLoadDocument(payload: DocumentHookPayload<Unit>): ByteArray? {
                                if (rejectLoad && !failAfterLoad) error("load failed")
                                return null
                            }

                            override suspend fun afterLoadDocument(payload: DocumentHookPayload<Unit>) {
                                if (rejectLoad && failAfterLoad) error("load failed")
                            }
                        },
                    ),
                ),
            )
            try {
                val failure = assertFailsWith<IllegalStateException> {
                    server.openDirectConnection("failed-load", Unit)
                }
                assertEquals("load failed", failure.message)
                assertTrue(engines.single().closed)
                assertEquals(0, server.documentsCount)

                rejectLoad = false
                val retry = server.openDirectConnection("failed-load", Unit)
                assertEquals(2, engines.size)
                assertFalse(engines.last().closed)
                assertEquals(1, server.documentsCount)
                retry.disconnect()
            } finally {
                server.shutdown()
            }
            assertTrue(engines.all { it.closed })
        }
    }

    @Test
    fun `failed load cleanup preserves the original error and releases every resource`() = runBlocking {
        val engine = FakeCrdtDocument()
        val events = mutableListOf<String>()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = CrdtDocumentFactory { engine },
                extensions = listOf(
                    object : HocuspocusExtension<Unit> {
                        override suspend fun afterLoadDocument(payload: DocumentHookPayload<Unit>) {
                            error("load failed")
                        }

                        override suspend fun onLoadDocumentFailure(payload: DocumentHookPayload<Unit>) {
                            events += "first"
                            error("cleanup failed")
                        }
                    },
                    object : HocuspocusExtension<Unit> {
                        override suspend fun onLoadDocumentFailure(payload: DocumentHookPayload<Unit>) {
                            events += "second"
                        }

                        override suspend fun afterUnloadDocument(payload: UnloadDocumentPayload<Unit>) {
                            events += "unload"
                        }
                    },
                ),
            ),
        )
        try {
            val failure = assertFailsWith<IllegalStateException> {
                server.openDirectConnection("rejected", Unit)
            }
            assertEquals("load failed", failure.message)
            assertEquals("cleanup failed", failure.suppressed.single().message)
            assertEquals(listOf("first", "second"), events)
            assertTrue(engine.closed)
            assertNull(server.document("rejected"))
        } finally {
            server.shutdown()
        }
    }

    @Test
    fun `a replacement can unload while the previous instance finishes cleanup`() = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = fakeDocumentFactory(),
                extensions = listOf(object : HocuspocusExtension<Unit> {
                    override suspend fun afterUnloadDocument(payload: UnloadDocumentPayload<Unit>) {
                        if (entered.complete(Unit)) release.await()
                    }
                }),
            ),
        )
        val original = server.openDirectConnection("reopened", Unit)
        val closing = async { original.disconnect() }
        try {
            withTimeout(2.seconds) {
                entered.await()
                val replacement = server.openDirectConnection("reopened", Unit)
                val document = replacement.document
                replacement.disconnect()
                assertTrue(document.isDestroyed)
                assertNull(server.document("reopened"))
            }
        } finally {
            release.complete(Unit)
            closing.await()
            server.shutdown()
        }
    }

    @Test
    fun `connection cannot overwrite or remove awareness owned by another connection`() = runBlocking {
        var ignoredSocketId: String? = null
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = fakeDocumentFactory(),
                allowAnonymous = true,
                extensions = listOf(
                    object : HocuspocusExtension<Unit> {
                        override suspend fun beforeHandleAwareness(payload: AwarenessHookPayload<Unit>) {
                            if (payload.connection?.socketId == ignoredSocketId) {
                                payload.ignoredClientIds += 7
                                payload.states.remove(8)
                            }
                        }
                    },
                ),
            ),
        )
        val firstSession = server.openSession(
            RecordingTransport(),
            HocuspocusRequest("ws://test/collab"),
            Unit,
        )
        val secondSession = server.openSession(
            RecordingTransport(),
            HocuspocusRequest("ws://test/collab"),
            Unit,
        )
        val document = HocuspocusDocument(server, "owned-awareness", FakeCrdtDocument())
        val first = HocuspocusConnection(
            firstSession,
            document,
            ConnectionAttempt(
                server,
                firstSession.request,
                RoutingKey(document.name),
                firstSession.socketId,
                MutableContext(Unit),
            ),
        )
        val second = HocuspocusConnection(
            secondSession,
            document,
            ConnectionAttempt(
                server,
                secondSession.request,
                RoutingKey(document.name),
                secondSession.socketId,
                MutableContext(Unit),
            ),
        )
        first.start()
        second.start()
        document.applyAwareness(
            first,
            listOf(AwarenessEntry(7, 1, JsonPrimitive("first"))),
            first.transactionOrigin,
        )
        ignoredSocketId = second.socketId

        document.applyAwareness(
            second,
            listOf(AwarenessEntry(7, 2, JsonPrimitive("second"))),
            second.transactionOrigin,
        )
        document.applyAwareness(
            second,
            listOf(AwarenessEntry(7, 2, null)),
            second.transactionOrigin,
        )
        document.applyAwareness(
            second,
            listOf(AwarenessEntry(8, 1, JsonPrimitive("ignored"))),
            second.transactionOrigin,
        )
        assertEquals(JsonPrimitive("first"), document.awarenessStates()[7])
        assertTrue(8 !in document.awarenessStates())

        first.abort()
        second.abort()
        firstSession.terminate(CloseEvents.ResetConnection)
        secondSession.terminate(CloseEvents.ResetConnection)
        server.shutdown()
    }

    @Test
    fun `dispatches only hooks actually implemented by an extension`() = runBlocking {
        val persistenceOnly = DatabaseExtension<Unit>(
            storage = object : DocumentStorage {
                override suspend fun load(documentName: String): ByteArray? = null

                override suspend fun store(documentName: String, state: ByteArray) = Unit
            },
        )
        val changeOnly = object : HocuspocusExtension<Unit> {
            override suspend fun onChange(payload: ChangePayload<Unit>) = Unit
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = fakeDocumentFactory(),
                extensions = listOf(persistenceOnly, changeOnly),
            ),
        )

        assertFalse(server.hasMessageHooks)
        assertFalse(server.hasBeforeSyncHooks)
        assertTrue(server.hasChangeHooks)
        server.shutdown()
    }

    @Test
    fun `owned document storage closes during shutdown`() = runBlocking {
        val closed = AtomicBoolean()
        val storage = object : DocumentStorage, AutoCloseable {
            override suspend fun load(documentName: String): ByteArray? = null

            override suspend fun store(documentName: String, state: ByteArray) = Unit

            override fun close() {
                closed.set(true)
            }
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = fakeDocumentFactory(),
                extensions = listOf(
                    DatabaseExtension<Unit>(storage, closeOnDestroy = true),
                ),
            ),
        )

        server.start()
        server.shutdown()

        assertTrue(closed.get())
    }

    @Test
    fun `shutdown fails and remains retryable when document unload is vetoed`() = runBlocking {
        val rejectUnload = AtomicBoolean(true)
        val reported = mutableListOf<Throwable>()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = fakeDocumentFactory(),
                extensions = listOf(
                    object : HocuspocusExtension<Unit> {
                        override suspend fun beforeUnloadDocument(payload: UnloadDocumentPayload<Unit>) {
                            if (rejectUnload.get()) error("keep document loaded")
                        }
                    },
                ),
                onError = reported::add,
            ),
        )
        server.openDirectConnection("vetoed", Unit)

        val failure = assertFailsWith<HocuspocusShutdownException> { server.shutdown() }

        assertEquals("keep document loaded", failure.failures.single().message)
        assertEquals(listOf("keep document loaded"), reported.map(Throwable::message))
        assertEquals(1, server.documentsCount)
        assertNotNull(server.document("vetoed"))

        rejectUnload.set(false)
        server.shutdown()

        assertEquals(0, server.documentsCount)
    }

    @Test
    fun `after unload failures do not skip later cleanup hooks`() = runBlocking {
        val hooks = mutableListOf<String>()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = fakeDocumentFactory(),
                extensions = listOf(
                    object : HocuspocusExtension<Unit> {
                        override val priority: Int = 200

                        override suspend fun afterUnloadDocument(payload: UnloadDocumentPayload<Unit>) {
                            hooks += "failing"
                            error("after unload failed")
                        }
                    },
                    object : HocuspocusExtension<Unit> {
                        override val priority: Int = 100

                        override suspend fun afterUnloadDocument(payload: UnloadDocumentPayload<Unit>) {
                            hooks += "cleanup"
                        }
                    },
                ),
            ),
        )
        val direct = server.openDirectConnection("after-unload-failure", Unit)

        val failure = assertFailsWith<IllegalStateException> { direct.disconnect() }

        assertEquals("after unload failed", failure.message)
        assertEquals(listOf("failing", "cleanup"), hooks)
        assertNull(server.document("after-unload-failure"))
        server.shutdown()
    }

    @Test
    fun `destroy failures do not skip later hooks and shutdown remains retryable`() = runBlocking {
        val attempts = AtomicInteger()
        val hooks = mutableListOf<String>()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = fakeDocumentFactory(),
                extensions = listOf(
                    object : HocuspocusExtension<Unit> {
                        override val priority: Int = 200

                        override suspend fun onDestroy(server: HocuspocusServer<Unit>) {
                            hooks += "failing"
                            if (attempts.incrementAndGet() == 1) error("destroy failed")
                        }
                    },
                    object : HocuspocusExtension<Unit> {
                        override val priority: Int = 100

                        override suspend fun onDestroy(server: HocuspocusServer<Unit>) {
                            hooks += "cleanup"
                        }
                    },
                ),
            ),
        )
        server.start()

        val failure = assertFailsWith<HocuspocusShutdownException> { server.shutdown() }

        assertEquals("destroy failed", failure.failures.single().message)
        assertEquals(listOf("failing", "cleanup"), hooks)
        server.shutdown()
        assertEquals(listOf("failing", "cleanup", "failing", "cleanup"), hooks)
    }

    @Test
    fun `malformed outer frames close as unauthorized even when error reporting fails`() = runBlocking {
        val transport = RecordingTransport()
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(
                documentFactory = fakeDocumentFactory(),
                onError = { error("error callback failed") },
            ),
        )
        val session = server.openSession(transport, HocuspocusRequest("ws://test/collab"), Unit)

        session.handleBinary(byteArrayOf(0x80.toByte()))

        assertEquals(CloseEvents.Unauthorized, withTimeout(2.seconds) { transport.closed.receive() })
        server.shutdown()
    }

    @Test
    fun `rejected transport writes schedule one session termination`() = runBlocking {
        val dispatcher = PausedDispatcher()
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(
                documentFactory = fakeDocumentFactory(),
                allowAnonymous = true,
            ),
            parentScope = CoroutineScope(dispatcher),
        )
        val session = server.openSession(
            RejectingTransport(),
            HocuspocusRequest("ws://test/collab"),
            Unit,
        )
        val baselineTasks = dispatcher.pendingTaskCount

        repeat(100) { session.send(byteArrayOf(1)) }

        assertEquals(baselineTasks + 1, dispatcher.pendingTaskCount)
        session.terminate(CloseEvents.ResetConnection)
        server.shutdown()
    }

    @Test
    fun `established queue overflow schedules one connection abort`() = runBlocking {
        val dispatcher = PausedDispatcher()
        val server = HocuspocusServer(
            HocuspocusConfiguration<Unit>(
                documentFactory = fakeDocumentFactory(),
                allowAnonymous = true,
                maxEstablishedQueueSize = 1,
            ),
            parentScope = CoroutineScope(dispatcher),
        )
        val session = server.openSession(
            RejectingTransport(),
            HocuspocusRequest("ws://test/collab"),
            Unit,
        )
        val routingKey = RoutingKey("queued")
        val document = HocuspocusDocument(server, routingKey.documentName, FakeCrdtDocument())
        val connection = HocuspocusConnection(
            session,
            document,
            ConnectionAttempt(
                server,
                session.request,
                routingKey,
                session.socketId,
                MutableContext(Unit),
            ),
        )
        val bytes = FrameCodec.encode(routingKey, MessageType.Ping)
        val inbound = InboundFrame(null, FrameCodec.decodeView(bytes), bytes.size)
        val baselineTasks = dispatcher.pendingTaskCount

        repeat(100) { assertFalse(connection.enqueue(inbound)) }

        assertEquals(baselineTasks + 1, dispatcher.pendingTaskCount)
        connection.abort()
        session.terminate(CloseEvents.ResetConnection)
        server.shutdown()
    }

    @Test
    fun `skip further hooks fails outside the store lifecycle`() = runBlocking {
        val created = AtomicBoolean()
        val lowerPriorityCalled = AtomicBoolean()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = CrdtDocumentFactory {
                    created.set(true)
                    FakeCrdtDocument()
                },
                extensions = listOf(
                    object : HocuspocusExtension<Unit> {
                        override val priority: Int = 200

                        override suspend fun onCreateDocument(
                            payload: CreateDocumentPayload<Unit>,
                        ): CrdtDocumentOptions? = throw SkipFurtherHooksException()
                    },
                    object : HocuspocusExtension<Unit> {
                        override val priority: Int = 100

                        override suspend fun onCreateDocument(
                            payload: CreateDocumentPayload<Unit>,
                        ): CrdtDocumentOptions? {
                            lowerPriorityCalled.set(true)
                            return null
                        }
                    },
                ),
            ),
        )

        assertFailsWith<SkipFurtherHooksException> {
            server.openDirectConnection("rejected", Unit)
        }
        assertFalse(created.get())
        assertFalse(lowerPriorityCalled.get())
        server.shutdown()
    }

    @Test
    fun `skip further hooks marks a store generation as handled`() = runBlocking {
        val highPriorityStores = AtomicInteger()
        val lowerPriorityStores = AtomicInteger()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = fakeDocumentFactory(),
                extensions = listOf(
                    object : HocuspocusExtension<Unit> {
                        override val priority: Int = 200

                        override suspend fun onStoreDocument(payload: StorePayload<Unit>) {
                            highPriorityStores.incrementAndGet()
                            throw SkipFurtherHooksException()
                        }
                    },
                    object : HocuspocusExtension<Unit> {
                        override val priority: Int = 100

                        override suspend fun onStoreDocument(payload: StorePayload<Unit>) {
                            lowerPriorityStores.incrementAndGet()
                        }
                    },
                ),
            ),
        )
        val direct = server.openDirectConnection("stored", Unit)

        direct.transact(FakeCrdtDocument::class) { it.value += 1 }
        direct.disconnect()

        assertEquals(1, highPriorityStores.get())
        assertEquals(0, lowerPriorityStores.get())
        assertEquals(0, server.documentsCount)
        server.shutdown()
    }

    @Test
    fun `a cancelled debounce job cannot start a second store while disconnect flushes`() = runBlocking {
        lateinit var scheduler: DocumentStoreScheduler<Unit>
        lateinit var worker: Thread
        val stores = AtomicInteger()
        val dispatcher = object : CoroutineDispatcher() {
            override fun dispatch(context: CoroutineContext, block: Runnable) {
                // markDirty still holds the scheduler monitor here. Let the job start
                // and block on that monitor, then retire it before it can read the deadline.
                worker = Thread.ofPlatform().daemon().start(block)
                val deadline = System.nanoTime() + 5.seconds.inWholeNanoseconds
                while (worker.state != Thread.State.BLOCKED && System.nanoTime() < deadline) {
                    Thread.sleep(1)
                }
                scheduler.cancelPendingStore()
            }
        }
        scheduler = DocumentStoreScheduler(
            scope = CoroutineScope(coroutineContext + dispatcher),
            configuration = HocuspocusConfiguration(documentFactory = fakeDocumentFactory()),
            onStore = {
                scheduler.performStore { _, _ ->
                    stores.incrementAndGet()
                    kotlinx.coroutines.yield()
                }
            },
            onError = { throw it },
        )
        scheduler.markDirty(Unit, TransactionOrigin.Local(Unit), awaitChangeHook = false)
        worker.join(5_000)
        assertFalse(worker.isAlive)
        assertEquals(0, stores.get())
        scheduler.flush()
        assertEquals(1, stores.get())
    }

    @Test
    fun `document unload waits for change hooks scheduled by completed mutations`() = runBlocking {
        val changeStarted = CompletableDeferred<Unit>()
        val releaseChange = CompletableDeferred<Unit>()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = fakeDocumentFactory(),
                extensions = listOf(
                    object : HocuspocusExtension<Unit> {
                        override suspend fun onChange(payload: ChangePayload<Unit>) {
                            changeStarted.complete(Unit)
                            releaseChange.await()
                        }
                    },
                ),
            ),
        )
        val direct = server.openDirectConnection("pending-change", Unit)

        direct.transact(FakeCrdtDocument::class) { it.value += 1 }
        changeStarted.await()
        val disconnect = async { direct.disconnect() }

        assertNotNull(server.document("pending-change"))
        assertFalse(disconnect.isCompleted)
        releaseChange.complete(Unit)
        disconnect.await()

        assertNull(server.document("pending-change"))
        server.shutdown()
    }

    @Test
    fun `contextual storage receives request and last transaction context`() = runBlocking {
        var loadRequest: DocumentLoadRequest<String>? = null
        var storeRequest: DocumentStoreRequest<String>? = null
        val storage = object : ContextualDocumentStorage<String> {
            override suspend fun load(request: DocumentLoadRequest<String>): ByteArray? {
                loadRequest = request
                return null
            }

            override suspend fun store(request: DocumentStoreRequest<String>) {
                storeRequest = request
            }
        }
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = fakeDocumentFactory(),
                extensions = listOf(DatabaseExtension(storage)),
            ),
        )
        val direct = server.openDirectConnection("tenant-a:document", "tenant-a")

        direct.transact(FakeCrdtDocument::class) { it.value += 1 }
        direct.disconnect()

        assertEquals("tenant-a", assertNotNull(loadRequest).context)
        assertEquals("tenant-a:document", assertNotNull(loadRequest).documentName)
        assertEquals("tenant-a", assertNotNull(storeRequest).lastContext)
        assertEquals(0, assertNotNull(storeRequest).activeConnections)
        assertTrue(assertNotNull(storeRequest).state.isNotEmpty())
        server.shutdown()
    }

    private fun fakeDocumentFactory(): CrdtDocumentFactory = CrdtDocumentFactory { FakeCrdtDocument() }

    private class FakeCrdtDocument : CrdtDocument {
        var value: Int = 0
        var closed: Boolean = false
            private set

        override fun encodeStateVector(): ByteArray = byteArrayOf(value.toByte())

        override fun encodeStateAsUpdate(encodedStateVector: ByteArray): ByteArray = byteArrayOf(value.toByte())

        override fun mergeUpdates(updates: List<ByteArray>): ByteArray = updates.last().copyOf()

        override fun containsUpdate(update: ByteArray): Boolean = update.contentEquals(encodeStateAsUpdate())

        override fun applyUpdate(update: ByteArray, origin: Any?): List<CrdtUpdate> {
            check(!closed)
            value = update.firstOrNull()?.toInt() ?: 0
            return listOf(CrdtUpdate(update.copyOf(), origin))
        }

        override fun <N : Any> transact(
            nativeType: KClass<N>,
            origin: Any?,
            mutation: (N) -> Unit,
        ): List<CrdtUpdate> {
            check(!closed)
            require(nativeType.isInstance(this))
            @Suppress("UNCHECKED_CAST")
            mutation(this as N)
            return listOf(CrdtUpdate(encodeStateAsUpdate(), origin))
        }

        override fun close() {
            closed = true
        }
    }

    private class RecordingTransport : SocketTransport {
        private val open = AtomicBoolean(true)
        val closed: Channel<CloseEvent> = Channel(Channel.UNLIMITED)

        override val isOpen: Boolean
            get() = open.get()

        override fun send(bytes: ByteArray): Boolean = open.get()

        override fun close(code: Int, reason: String) {
            if (open.compareAndSet(true, false)) closed.trySend(CloseEvent(code, reason))
        }
    }

    private class RejectingTransport : SocketTransport {
        override val isOpen: Boolean = true

        override fun send(bytes: ByteArray): Boolean = false

        override fun close(code: Int, reason: String) = Unit
    }

    private class PausedDispatcher : CoroutineDispatcher() {
        private val tasks = ConcurrentLinkedQueue<Runnable>()

        val pendingTaskCount: Int
            get() = tasks.size

        override fun dispatch(context: CoroutineContext, block: Runnable) {
            tasks.add(block)
        }
    }
}
