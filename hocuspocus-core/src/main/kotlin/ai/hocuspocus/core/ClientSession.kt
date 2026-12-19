package ai.hocuspocus.core

import ai.hocuspocus.protocol.AuthenticationCodec
import ai.hocuspocus.protocol.ClientAuthentication
import ai.hocuspocus.protocol.DecodeLimits
import ai.hocuspocus.protocol.FrameCodec
import ai.hocuspocus.protocol.HocuspocusFrameView
import ai.hocuspocus.protocol.MessageType
import ai.hocuspocus.protocol.ServerAuthentication
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import java.util.ArrayDeque
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import kotlin.coroutines.coroutineContext

private sealed interface RouteState<C : Any>

internal data class InboundFrame(
    val rawMessage: ByteArray?,
    val frame: HocuspocusFrameView,
    val size: Int,
)

private class PendingRoute<C : Any>(
    val attempt: ConnectionAttempt<C>,
) : RouteState<C> {
    val queue: ArrayDeque<InboundFrame> = ArrayDeque()
    var queuedBytes: Long = 0
    var authenticating: Boolean = false
    var authenticationJob: Job? = null
}

private class EstablishedRoute<C : Any>(
    val connection: HocuspocusConnection<C>,
) : RouteState<C>

public class ClientSession<C : Any> internal constructor(
    internal val server: HocuspocusServer<C>,
    private val transport: SocketTransport,
    public val request: HocuspocusRequest,
    public val socketId: String,
    private val initialContext: C,
) {
    private val stateMutex: Mutex = Mutex()
    private val routes: MutableMap<String, RouteState<C>> = linkedMapOf()

    @Volatile
    private var establishedRoutes: Map<String, HocuspocusConnection<C>> = emptyMap()
    private val closed: AtomicBoolean = AtomicBoolean()
    private val terminationScheduled: AtomicBoolean = AtomicBoolean()
    private val hasAuthenticated: AtomicBoolean = AtomicBoolean()
    private val connectionEstablishedAtNanos: Long = System.nanoTime()
    private val lastMessageReceivedAtNanos: AtomicLong = AtomicLong(connectionEstablishedAtNanos)
    private var totalQueuedBytes: Long = 0
    private var totalQueuedMessages: Long = 0
    private val frameLimits: DecodeLimits = DecodeLimits(
        maxByteArraySize = server.configuration.maxFrameSize,
        maxStringSize = server.configuration.maxRoutingKeyLength,
        maxAwarenessEntries = server.configuration.maxAwarenessEntriesPerMessage,
    )
    private val authenticationLimits: DecodeLimits = DecodeLimits(
        maxByteArraySize = server.configuration.maxFrameSize,
        maxStringSize = server.configuration.maxAuthenticationStringLength,
        maxAwarenessEntries = server.configuration.maxAwarenessEntriesPerMessage,
    )

    private val connectionTimeoutJob: Job = server.scope.launch {
        while (isActive) {
            delay(server.configuration.timeout)
            if (hasAuthenticated.get() &&
                (transport as? HeartbeatSocketTransport)?.heartbeatTimeoutEnabled == true
            ) {
                continue
            }
            val referenceTime = if (hasAuthenticated.get()) {
                lastMessageReceivedAtNanos.get()
            } else {
                connectionEstablishedAtNanos
            }
            if (System.nanoTime() - referenceTime >= server.configuration.timeout.inWholeNanoseconds) {
                terminate(CloseEvents.ConnectionTimeout)
                break
            }
        }
    }

    /** Report out-of-band activity such as a WebSocket pong without extending the auth deadline. */
    public fun touch() {
        if (!closed.get()) lastMessageReceivedAtNanos.set(System.nanoTime())
    }

    public suspend fun handleBinary(bytes: ByteArray) {
        handleBinary(bytes, ownsBytes = false)
    }

    /**
     * Handles a frame whose byte array is exclusively owned by this session.
     *
     * Transport integrations should prefer this method when their receive API
     * returns a fresh array. It preserves the public [handleBinary] defensive
     * ownership contract while avoiding a redundant inbound copy.
     */
    public suspend fun handleBinaryOwned(bytes: ByteArray) {
        handleBinary(bytes, ownsBytes = true)
    }

    private suspend fun handleBinary(bytes: ByteArray, ownsBytes: Boolean) {
        if (closed.get()) return
        touch()
        if (bytes.size > server.configuration.maxFrameSize) {
            terminate(CloseEvents.MessageTooBig)
            return
        }
        // The queued view outlives this call. Only the owned API transfers its backing array.
        val input = if (ownsBytes) bytes else bytes.copyOf()
        val frame = try {
            FrameCodec.decodeView(input, frameLimits)
        } catch (error: Throwable) {
            server.reportError(error)
            terminate(CloseEvents.Unauthorized)
            return
        }
        if (frame.routingKey.documentName.length > server.configuration.maxDocumentNameLength) {
            terminate(CloseEvents.ResetConnection)
            return
        }
        val rawKey = frame.rawRoutingKey
        val inbound = InboundFrame(
            rawMessage = if (server.hasMessageHooks) input else null,
            frame = frame,
            size = bytes.size,
        )
        val establishedSnapshot = establishedRoutes
        val establishedFastPath = establishedSnapshot[rawKey]
            ?: if (rawKey == frame.routingKey.documentName) {
                null
            } else {
                establishedSnapshot[frame.routingKey.documentName]
            }
        if (establishedFastPath != null) {
            establishedFastPath.enqueue(inbound)
            return
        }
        var established: HocuspocusConnection<C>? = null
        var pendingToAuthenticate: PendingRoute<C>? = null
        var authentication: ClientAuthentication? = null
        var limitExceeded: CloseEvent? = null

        stateMutex.withLock {
            if (closed.get()) return
            val current = routes[rawKey]
                ?: routes[frame.routingKey.documentName].takeIf { it is EstablishedRoute }
            if (current is EstablishedRoute) {
                established = current.connection
                return@withLock
            }
            val pending = current as? PendingRoute ?: run {
                if (routes.size >= server.configuration.maxDocumentsPerSocket) {
                    limitExceeded = CloseEvents.ResetConnection
                    return@withLock
                }
                if (routes.values.count { it is PendingRoute } >= server.configuration.maxPendingDocuments) {
                    limitExceeded = CloseEvents.ResetConnection
                    return@withLock
                }
                PendingRoute(
                    ConnectionAttempt(
                        server = server,
                        request = request,
                        routingKey = frame.routingKey,
                        socketId = socketId,
                        context = MutableContext(initialContext),
                    ),
                ).also { routes[rawKey] = it }
            }

            if (frame.type == MessageType.Auth && !pending.authenticating) {
                authentication = try {
                    AuthenticationCodec.decodeClient(
                        frame.payloadReader(authenticationLimits),
                    )
                } catch (error: Throwable) {
                    server.reportError(error)
                    limitExceeded = CloseEvents.ResetConnection
                    return@withLock
                }
                pending.authenticating = true
                pendingToAuthenticate = pending
                return@withLock
            }

            val nextBytes = totalQueuedBytes + bytes.size.toLong()
            val nextMessages = totalQueuedMessages + 1
            if (
                nextBytes > server.configuration.maxUnauthenticatedQueueSize.toLong() ||
                nextMessages > server.configuration.maxUnauthenticatedQueueMessages.toLong()
            ) {
                limitExceeded = CloseEvents.ResetConnection
                return@withLock
            }
            pending.queue.addLast(inbound)
            pending.queuedBytes += bytes.size.toLong()
            totalQueuedBytes = nextBytes
            totalQueuedMessages = nextMessages
        }

        limitExceeded?.let {
            terminate(it)
            return
        }
        established?.enqueue(inbound)
        val pending = pendingToAuthenticate ?: return
        val auth = authentication ?: return
        val job = server.scope.launch { authenticateRoute(rawKey, pending, auth) }
        stateMutex.withLock {
            if (routes[rawKey] === pending) pending.authenticationJob = job else job.cancel()
        }
    }

    public suspend fun close() {
        closeInternal(closeTransport = false, event = CloseEvents.Normal)
    }

    public suspend fun terminate(event: CloseEvent) {
        closeInternal(closeTransport = true, event = event)
    }

    internal fun send(bytes: ByteArray) {
        if (closed.get() || !transport.isOpen) return
        if (!transport.send(bytes)) {
            scheduleTermination()
        }
    }

    private fun scheduleTermination() {
        if (terminationScheduled.compareAndSet(false, true)) {
            server.scope.launch { terminate(CloseEvents.ResetConnection) }
        }
    }

    internal suspend fun removeConnection(connection: HocuspocusConnection<C>) {
        stateMutex.withLock {
            establishedRoutes = establishedRoutes.filterValues { established -> established !== connection }
            routes.entries.removeIf { (_, state) ->
                state is EstablishedRoute && state.connection === connection
            }
        }
    }

    private suspend fun authenticateRoute(
        rawKey: String,
        pending: PendingRoute<C>,
        authentication: ClientAuthentication,
    ) {
        var connection: HocuspocusConnection<C>? = null
        try {
            pending.attempt.providerVersion = authentication.providerVersion
            server.connect(pending.attempt)
            coroutineContext.ensureActive()
            if (!isPendingRoute(rawKey, pending)) return
            server.authenticate(AuthenticatePayload(pending.attempt, authentication.token))
            coroutineContext.ensureActive()
            if (!isPendingRoute(rawKey, pending)) return
            pending.attempt.connectionConfiguration.isAuthenticated = true
            send(
                FrameCodec.encode(
                    pending.attempt.routingKey,
                    MessageType.Auth,
                    AuthenticationCodec.encodeServer(
                        ServerAuthentication.Authenticated(
                            if (pending.attempt.connectionConfiguration.readOnly) {
                                ai.hocuspocus.protocol.AuthorizedScope.ReadOnly
                            } else {
                                ai.hocuspocus.protocol.AuthorizedScope.ReadWrite
                            },
                        ),
                    ),
                ),
            )

            val document = server.getOrLoadDocument(pending.attempt)
            val establishedConnection = HocuspocusConnection(this, document, pending.attempt)
            connection = establishedConnection
            establishedConnection.start()
            server.connected(ConnectedPayload(pending.attempt, establishedConnection))
            var queued: List<InboundFrame> = emptyList()
            var accepted = false
            stateMutex.withLock {
                if (!closed.get() && routes[rawKey] === pending) {
                    queued = pending.queue.toList()
                    totalQueuedBytes -= pending.queuedBytes
                    totalQueuedMessages -= pending.queue.size.toLong()
                    routes[rawKey] = EstablishedRoute(establishedConnection)
                    establishedRoutes = establishedRoutes + (rawKey to establishedConnection)
                    hasAuthenticated.set(true)
                    accepted = true
                }
            }
            if (!accepted) {
                establishedConnection.rejectBeforeEstablished()
                connection = null
                return
            }
            queued.forEach(establishedConnection::enqueue)
            connection = null
        } catch (error: CancellationException) {
            withContext(NonCancellable) {
                connection?.rejectBeforeEstablished()
            }
            stateMutex.withLock {
                if (routes[rawKey] === pending) {
                    routes.remove(rawKey)
                    totalQueuedBytes -= pending.queuedBytes
                    totalQueuedMessages -= pending.queue.size.toLong()
                }
            }
            throw error
        } catch (error: Throwable) {
            runCatching { connection?.rejectBeforeEstablished() }
                .onFailure(server::reportError)
            if (!isPendingRoute(rawKey, pending)) return
            // Clients may retry as soon as they observe PermissionDenied. Retire the failed
            // route first so that retry cannot be queued on it and discarded by cleanup.
            stateMutex.withLock {
                if (routes[rawKey] === pending) {
                    routes.remove(rawKey)
                    totalQueuedBytes -= pending.queuedBytes
                    totalQueuedMessages -= pending.queue.size.toLong()
                }
            }
            val authError = error as? HocuspocusAuthenticationException
            val event = authError?.event ?: CloseEvents.Forbidden
            if (authError == null) server.reportError(error)
            send(
                FrameCodec.encode(
                    pending.attempt.routingKey,
                    MessageType.Auth,
                    AuthenticationCodec.encodeServer(
                        ServerAuthentication.PermissionDenied(event.reason.ifBlank { "permission-denied" }),
                    ),
                ),
            )
        }
    }

    private suspend fun isPendingRoute(rawKey: String, pending: PendingRoute<C>): Boolean =
        stateMutex.withLock { !closed.get() && transport.isOpen && routes[rawKey] === pending }

    private suspend fun closeInternal(closeTransport: Boolean, event: CloseEvent) {
        if (!closed.compareAndSet(false, true)) return
        if (coroutineContext[Job] !== connectionTimeoutJob) connectionTimeoutJob.cancel()
        val connections = stateMutex.withLock {
            val established = routes.values.mapNotNull { (it as? EstablishedRoute)?.connection }
            routes.values.mapNotNull { (it as? PendingRoute)?.authenticationJob }.forEach(Job::cancel)
            routes.clear()
            establishedRoutes = emptyMap()
            totalQueuedBytes = 0
            totalQueuedMessages = 0
            established
        }
        connections.forEach { connection ->
            if (closeTransport) connection.abort(event) else connection.close(event)
        }
        if (closeTransport && transport.isOpen) transport.close(event.code, event.reason)
        server.sessionClosed(this)
    }
}
