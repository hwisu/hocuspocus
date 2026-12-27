package ai.hocuspocus.metrics

import ai.hocuspocus.core.DocumentHookPayload
import ai.hocuspocus.core.HocuspocusConfiguration
import ai.hocuspocus.core.HocuspocusExtension
import ai.hocuspocus.core.HocuspocusServer
import ai.hocuspocus.yks.YksDocumentFactory
import ai.hocuspocus.yks.transactYks
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class StructuredMetricsExtensionTest {
    @Test
    fun `a failed load frees the timing slot and corrects the document gauge`() = runBlocking {
        val sink = InMemoryMetricsSink()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                extensions = listOf(
                    StructuredMetricsExtension<Unit>(sink, StructuredMetricsConfiguration(maxTrackedOperations = 1)),
                    object : HocuspocusExtension<Unit> {
                        override suspend fun onLoadDocument(payload: DocumentHookPayload<Unit>): ByteArray? {
                            if (payload.document.name == "early") error("failed before load")
                            return null
                        }

                        override suspend fun afterLoadDocument(payload: DocumentHookPayload<Unit>) {
                            if (payload.document.name == "late") error("failed after load")
                        }
                    },
                ),
            ),
        )
        try {
            for (name in listOf("early", "late")) {
                assertFailsWith<IllegalStateException> { server.openDirectConnection(name, Unit) }
            }
            val points = sink.snapshot()
            assertEquals(1, points.count { it.name == "hocuspocus.document.load.duration" })
            assertEquals(0.0, points.last { it.name == "hocuspocus.documents" }.value)
        } finally {
            server.shutdown()
        }
    }

    @Test
    fun `records low-cardinality lifecycle and change metrics`() = runBlocking {
        val sink = InMemoryMetricsSink()
        val server = HocuspocusServer(
            HocuspocusConfiguration(
                documentFactory = YksDocumentFactory(),
                extensions = listOf(StructuredMetricsExtension<Unit>(sink)),
            ),
        )
        val connection = server.openDirectConnection("private-document-name", Unit)
        connection.transactYks { it.getText("body").insert(0, "metric") }
        connection.disconnect()
        eventually { sink.snapshot().any { it.name == "hocuspocus.change.bytes" } }
        server.shutdown()

        val points = sink.snapshot()
        assertTrue(points.any { it.name == "hocuspocus.document.load.duration" })
        assertTrue(points.any { it.name == "hocuspocus.document.store.duration" })
        assertTrue(points.any { it.name == "hocuspocus.server.stop" })
        assertFalse(points.any { "document" in it.attributes })
    }

    private suspend fun eventually(assertion: () -> Boolean) {
        withTimeout(2.seconds) {
            while (!assertion()) delay(5.milliseconds)
        }
    }
}
