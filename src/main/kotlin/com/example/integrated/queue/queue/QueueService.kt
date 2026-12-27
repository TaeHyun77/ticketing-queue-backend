package com.example.integrated.queue.queue

import com.example.integrated.queue.queue.dto.QueueChangePayload
import com.example.integrated.queue.queue.dto.QueueStatus
import com.example.integrated.queue.queue.dto.QueueStatusResponse
import com.example.integrated.queue.queue.dto.RegisterResult
import com.example.integrated.queue.queue.scheduler.QueueSchedulerService
import com.example.integrated.redis.pubsub.RedisPublisher
import com.example.integrated.reserveException.ErrorCode
import com.example.integrated.reserveException.ReserveException
import com.example.integrated.util.*
import com.fasterxml.jackson.databind.ObjectMapper
import kotlinx.coroutines.reactive.awaitFirstOrNull
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.springframework.core.io.ClassPathResource
import org.springframework.data.redis.core.ReactiveRedisTemplate
import org.springframework.data.redis.core.script.RedisScript
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseCookie
import org.springframework.http.ResponseEntity
import org.springframework.http.server.reactive.ServerHttpResponse
import org.springframework.stereotype.Service
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.time.Duration

@Service
class QueueService(
        private val openTimeChecker: OpenTimeChecker,
        private val queueTokenProvider: QueueTokenProvider,
        private val queueSchedulerService: QueueSchedulerService,
        private val redisPublisher: RedisPublisher,
        private val reactiveRedisTemplate: ReactiveRedisTemplate<String, String>,
        private val objectMapper: ObjectMapper
) : Loggable {

    companion object {
        // 참가열 토큰 만료 판정을 마스터 시계(redis TIME) 기준으로 수행하는 스크립트
        private val CHECK_ALLOW_EXPIRED_SCRIPT: RedisScript<Long> = RedisScript.of(
                ClassPathResource("scripts/check-allow-expired.lua"),
                Long::class.java
        )
    }

    suspend fun registerUserToWaitQueue(
            queueType: String,
            userId: String
    ): RegisterResult {
        openTimeChecker.validateOpen(queueType)

        val code = queueSchedulerService.enqueueOrAllow(queueType, userId)

        return when (code) {
            -1L, -2L -> RegisterResult.ALREADY_EXISTS
            0L -> RegisterResult.REGISTERED_WAIT
            else -> RegisterResult.REGISTERED_ALLOW
        }
    }

    suspend fun getWaitQueueRank(
        queueType: String,
        userId: String
    ): Long =
        reactiveRedisTemplate.opsForZSet()
            .rank("$queueType$WAIT_QUEUE", userId)
            .awaitFirstOrNull()
            ?.let { it + 1L }
            ?: -1L

    suspend fun getAdmittedThrough(
        queueType: String
    ): Long =
        reactiveRedisTemplate.opsForValue()
            .get("$ADMITTED_COUNTER_KEY_PREFIX$queueType")
            .awaitFirstOrNull()
            ?.toLongOrNull()
            ?: 0L

    suspend fun getQueueStatus(
        queueType: String,
        userId: String
    ): QueueStatusResponse {
        val rank = getWaitQueueRank(queueType, userId)
        if (rank > 0) {
            return QueueStatusResponse(QueueStatus.WAIT, rank)
        }

        if (!isAllowTokenExpired(queueType, userId)) {
            return QueueStatusResponse(QueueStatus.ALLOW)
        }

        return QueueStatusResponse(QueueStatus.NONE)
    }

    suspend fun cancelUser(
        queueType: String,
        userId: String
    ): Boolean {
        val location = queueSchedulerService.cancelUser(queueType, userId)
        val removed = location != "none"

        if (removed) {
            val payload = objectMapper.writeValueAsString(
                    QueueChangePayload(
                            queueType = queueType,
                            event = "cancel",
                            ids = setOf(userId)
                    )
            )
            redisPublisher.publish(CHANNEL_NAME, payload)
        }
        return removed
    }

    suspend fun moveToWaitQueueTail(
        queueType: String,
        userId: String
    ): Boolean = queueSchedulerService.moveToTail(queueType, userId) > 0

    suspend fun issueAccessTokenCookie(
            queueType: String,
            userId: String,
            response: ServerHttpResponse
    ): ResponseEntity<String> {
        val expireAtMs = queueSchedulerService.confirmAdmission(queueType, userId)

        if (expireAtMs != null) {
            val encodedName = URLEncoder.encode(userId, StandardCharsets.UTF_8)
            val cookieName = "reserve-user-access-cookie-$encodedName"

            val token = queueTokenProvider.issue(queueType, userId, expireAtMs)

            val responseCookie = ResponseCookie.from(cookieName, token)
                    .path("/")
                    .maxAge(Duration.ofSeconds(600))
                    .build()

            response.addCookie(responseCookie)

            return ResponseEntity.ok("쿠키 발급 완료")
        } else {
            throw ReserveException(HttpStatus.BAD_REQUEST, ErrorCode.FAILED_TO_STORE_TOKEN_IN_COOKIE)
        }
    }

    suspend fun isAllowTokenValid(
            queueType: String,
            userId: String,
            token: String
    ): Boolean = queueTokenProvider.isValid(token, queueType, userId) && !isAllowTokenExpired(queueType, userId)

    suspend fun isAllowTokenExpired(
            queueType: String,
            userId: String
    ): Boolean = findAllowExpireAt(queueType, userId) == null

    // 참가열에 있는 사용자의 만료 시각(ms). 만료됐거나 참가열에 없으면 null
    private suspend fun findAllowExpireAt(
            queueType: String,
            userId: String
    ): Long? {
        val key = "$queueType$ALLOW_QUEUE"

        // 만료 판정을 마스터 시계(redis TIME) 기준으로 수행해 앱 서버 clock skew를 제거한다.
        // 반환 0 또는 null = 만료 또는 미존재
        return reactiveRedisTemplate
                .execute(CHECK_ALLOW_EXPIRED_SCRIPT, listOf(key), listOf(userId))
                .next()
                .awaitSingleOrNull()
                ?.takeIf { it > 0L }
    }
}
