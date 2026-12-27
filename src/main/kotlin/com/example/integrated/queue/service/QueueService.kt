package com.example.integrated.queue.service

import com.example.integrated.error.BusinessException
import com.example.integrated.error.ErrorCode
import com.example.integrated.queue.dto.AdmissionProgress
import com.example.integrated.queue.dto.RegisterResult
import com.example.integrated.queue.dto.WaitPosition
import com.example.integrated.queue.repository.ADMITTED_COUNTER_KEY_PREFIX
import com.example.integrated.queue.repository.ADMITTED_SEQ_KEY_PREFIX
import com.example.integrated.queue.repository.ALLOW_QUEUE
import com.example.integrated.queue.repository.QueueRepository
import com.example.integrated.queue.repository.WAIT_QUEUE
import com.example.integrated.util.Loggable
import kotlinx.coroutines.reactor.awaitSingle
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
        private val queueRepository: QueueRepository,
        private val reactiveRedisTemplate: ReactiveRedisTemplate<String, String>
) : Loggable {

    companion object {
        // 참가열 토큰 만료 판정을 마스터 시계(redis TIME) 기준으로 수행하는 스크립트
        private val CHECK_ALLOW_EXPIRED_SCRIPT: RedisScript<Long> = RedisScript.of(
                ClassPathResource("scripts/check-allow-expired.lua"),
                Long::class.java
        )

        private val FIND_WAIT_POSITION_SCRIPT: RedisScript<List<*>> = RedisScript.of(
                ClassPathResource("scripts/find-wait-position.lua"),
                List::class.java
        )
    }

    suspend fun registerUserToWaitQueue(
            queueType: String,
            userId: String
    ): RegisterResult {
        openTimeChecker.validateOpen(queueType)

        val code = queueRepository.enqueueOrAllow(queueType, userId)

        return when (code) {
            -1L, -2L -> RegisterResult.ALREADY_EXISTS
            0L -> RegisterResult.REGISTERED_WAIT
            else -> RegisterResult.REGISTERED_ALLOW
        }
    }

    // 순번과 번호는 같은 시점의 값이어야 하므로 스크립트 하나로 읽는다. 대기열에 없으면 null
    suspend fun findWaitPosition(queueType: String, userId: String): WaitPosition? {
        val keys = listOf("$queueType$WAIT_QUEUE", "$ADMITTED_COUNTER_KEY_PREFIX$queueType")
        val (rank, seq, admittedThrough) = reactiveRedisTemplate.execute(FIND_WAIT_POSITION_SCRIPT, keys, listOf(userId))
                .next()
                .awaitSingle()
                .map { it as Long }

        return if (rank > 0) WaitPosition(rank, seq, admittedThrough) else null
    }

    suspend fun getAdmissionProgress(queueType: String): AdmissionProgress {
        val keys = listOf("$ADMITTED_SEQ_KEY_PREFIX$queueType", "$ADMITTED_COUNTER_KEY_PREFIX$queueType")
        val (lastSeq, admittedThrough) = reactiveRedisTemplate.opsForValue().multiGet(keys).awaitSingle()

        return AdmissionProgress(lastSeq?.toLongOrNull() ?: 0L, admittedThrough?.toLongOrNull() ?: 0L)
    }

    suspend fun cancelUser(
        queueType: String,
        userId: String
    ): Boolean = queueRepository.cancelUser(queueType, userId) != "none"

    suspend fun moveToWaitQueueTail(
        queueType: String,
        userId: String
    ): Boolean = queueRepository.moveToTail(queueType, userId) > 0

    suspend fun issueQueueToken(
            queueType: String,
            userId: String,
            response: ServerHttpResponse
    ): ResponseEntity<String> {
        val expireAtMs = queueRepository.confirmAdmission(queueType, userId)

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
            throw BusinessException(HttpStatus.BAD_REQUEST, ErrorCode.FAILED_TO_STORE_TOKEN_IN_COOKIE)
        }
    }

    suspend fun isQueueTokenValid(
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

        // 만료 판정을 마스터 시계(redis TIME) 기준으로 수행해 앱 서버 clock skew를 제거
        // 반환 0 또는 null = 만료 또는 미존재
        return reactiveRedisTemplate
                .execute(CHECK_ALLOW_EXPIRED_SCRIPT, listOf(key), listOf(userId))
                .next()
                .awaitSingleOrNull()
                ?.takeIf { it > 0L }
    }
}
