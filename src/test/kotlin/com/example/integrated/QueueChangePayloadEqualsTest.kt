package com.example.integrated

import com.example.integrated.queue.queue.dto.QueueChangePayload
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals

/**
 * equals 비교 순서를 바꾼 최적화가 동등성 의미를 바꾸지 않았는지 검증한다.
 * StateFlow conflation이 이 equals에 의존하므로, 필드 하나라도 다르면 반드시 다른 값으로 판정되어야 한다.
 */
class QueueChangePayloadEqualsTest {

    private val base = QueueChangePayload("concert", "promote", setOf("u1", "u2"), admittedThrough = 10, emitTs = 1000)

    @Test
    fun `모든 필드가 같으면 같은 값이고 hashCode도 같다`() {
        val same = QueueChangePayload("concert", "promote", setOf("u2", "u1"), admittedThrough = 10, emitTs = 1000)
        assertEquals(base, same)
        assertEquals(base.hashCode(), same.hashCode())
    }

    @Test
    fun `필드 하나만 달라도 다른 값이다`() {
        assertNotEquals(base, base.copy(queueType = "musical"))
        assertNotEquals(base, base.copy(event = "cancel"))
        assertNotEquals(base, base.copy(ids = setOf("u1")))
        assertNotEquals(base, base.copy(admittedThrough = 11))
        assertNotEquals(base, base.copy(emitTs = 1001))
    }
}
