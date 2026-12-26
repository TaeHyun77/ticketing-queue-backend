package com.example.integrated

import com.example.integrated.queue.queue.QueueTokenProvider
import io.jsonwebtoken.Jwts
import io.jsonwebtoken.security.Keys
import io.jsonwebtoken.security.WeakKeyException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class QueueTokenProviderTest {

    private val secret = "queue-token-secret-for-test-0123456789"
    private val provider = QueueTokenProvider(secret)

    private val queueType = "performance_1"
    private val userId = "user1"
    private val expireAtMs = System.currentTimeMillis() + 600_000

    @Test
    fun `같은 키를 가진 서버가 사용자, 대기열, 만료 시각을 읽을 수 있다`() {
        val token = provider.issue(queueType, userId, expireAtMs)

        val claims = Jwts.parser()
            .verifyWith(Keys.hmacShaKeyFor(secret.toByteArray()))
            .build()
            .parseSignedClaims(token)
            .payload

        assertEquals(userId, claims.subject)
        assertEquals(queueType, claims["queueType"])
        assertEquals(expireAtMs / 1000 * 1000, claims.expiration.time)
    }

    @Test
    fun `발급받은 사용자와 대기열이 모두 같아야 유효하다`() {
        val token = provider.issue(queueType, userId, expireAtMs)

        assertTrue(provider.isValid(token, queueType, userId))
        assertFalse(provider.isValid(token, queueType, "user2"))
        assertFalse(provider.isValid(token, "performance_2", userId))
    }

    @Test
    fun `만료된 토큰은 유효하지 않다`() {
        val token = provider.issue(queueType, userId, System.currentTimeMillis() - 1_000)

        assertFalse(provider.isValid(token, queueType, userId))
    }

    @Test
    fun `위조한 토큰은 유효하지 않다`() {
        val signedWithOtherKey = QueueTokenProvider("another-token-secret-for-test-0123456789")
            .issue(queueType, userId, expireAtMs)

        // user2가 자기 토큰의 내용만 user1 것으로 바꾼 경우
        val (header, _, signature) = provider.issue(queueType, "user2", expireAtMs).split(".")
        val replacedPayload = provider.issue(queueType, userId, expireAtMs).split(".")[1]

        assertFalse(provider.isValid(signedWithOtherKey, queueType, userId))
        assertFalse(provider.isValid("$header.$replacedPayload.$signature", queueType, userId))
    }

    @Test
    fun `JWT가 아닌 값은 유효하지 않다`() {
        // 만료 시각이 없던 예전 형식의 토큰 (HMAC 값만 있음)
        val oldFormat = "a".repeat(43)

        assertFalse(provider.isValid(oldFormat, queueType, userId))
        assertFalse(provider.isValid(" ", queueType, userId))
    }

    @Test
    fun `서명 키가 32바이트보다 짧으면 만들 수 없다`() {
        assertThrows<WeakKeyException> { QueueTokenProvider("short-key") }
    }
}
