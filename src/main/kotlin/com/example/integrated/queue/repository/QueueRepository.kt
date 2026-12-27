package com.example.integrated.queue.repository

import com.example.integrated.queue.dto.AdmissionProgress
import com.example.integrated.queue.dto.WaitPosition
import com.example.integrated.util.Loggable
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.springframework.beans.factory.annotation.Value
import org.springframework.core.io.ClassPathResource
import org.springframework.data.redis.core.ReactiveRedisTemplate
import org.springframework.data.redis.core.script.RedisScript
import org.springframework.stereotype.Component

// 대기열의 Redis 상태를 읽고 바꾸는 유일한 곳.
// 여러 키를 함께 바꾸는 일은 중간 상태가 보이지 않도록 Lua 스크립트 하나로 처리한다.
// @Repository는 예외 변환용 프록시를 만드는데, 여기서는 변환할 예외가 없어 @Component를 쓴다
@Component
class QueueRepository(
        @Value("\${queue.allow.max-capacity}")
        private val maxCapacity: Long,

        @Value("\${queue.allow.max-per-interval}")
        private val maxPerInterval: Long,

        @Value("\${queue.allow.token-ttl-ms}")
        private val tokenTtlMs: Long,

        @Value("\${queue.allow.confirm-ttl-ms}")
        private val confirmTtlMs: Long,

        private val reactiveRedisTemplate: ReactiveRedisTemplate<String, String>,
        meterRegistry: MeterRegistry
) : Loggable {

    companion object {
        private val REFILL_QUOTA_SCRIPT: RedisScript<Long> = RedisScript.of(
                ClassPathResource("scripts/refill-quota.lua"),
                Long::class.java
        )

        private val ENQUEUE_OR_ALLOW_SCRIPT: RedisScript<Long> = RedisScript.of(
                ClassPathResource("scripts/enqueue-or-allow.lua"),
                Long::class.java
        )

        private val SCHEDULE_PROMOTE_SCRIPT: RedisScript<Long> = RedisScript.of(
                ClassPathResource("scripts/schedule-promote.lua"),
                Long::class.java
        )

        private val CANCEL_USER_SCRIPT: RedisScript<String> = RedisScript.of(
                ClassPathResource("scripts/cancel-user.lua"),
                String::class.java
        )

        private val MOVE_TO_TAIL_SCRIPT: RedisScript<Long> = RedisScript.of(
                ClassPathResource("scripts/move-to-tail.lua"),
                Long::class.java
        )

        private val CONFIRM_ADMISSION_SCRIPT: RedisScript<List<*>> = RedisScript.of(
                ClassPathResource("scripts/confirm-admission.lua"),
                List::class.java
        )

        private val CHECK_ALLOW_EXPIRED_SCRIPT: RedisScript<Long> = RedisScript.of(
                ClassPathResource("scripts/check-allow-expired.lua"),
                Long::class.java
        )

        private val FIND_WAIT_POSITION_SCRIPT: RedisScript<List<*>> = RedisScript.of(
                ClassPathResource("scripts/find-wait-position.lua"),
                List::class.java
        )
    }

    private val admittedCounter = meterRegistry.counter("queue.admission.admitted")
    private val confirmedCounter = meterRegistry.counter("queue.admission.confirmed")

    // 다음 주기까지 입장시킬 수 있는 인원을 정하고 반환한다. 최근 intervalMs 동안 입장한 인원은 주기당 상한에서 뺌
    suspend fun refillQuota(intervalMs: Long): Long =
            reactiveRedisTemplate.execute(
                    REFILL_QUOTA_SCRIPT,
                    listOf(QueueKeys.ACTIVE_QUEUES, QueueKeys.ADMISSION_QUOTA),
                    listOf(maxCapacity.toString(), maxPerInterval.toString(), QueueKeys.ALLOW_QUEUE_SUFFIX, intervalMs.toString(), tokenTtlMs.toString(), QueueKeys.UNCONFIRMED_QUEUE_SUFFIX)
            )
                    .next()
                    .awaitSingle()

    suspend fun countWaitingUsers(queueType: String): Long =
            reactiveRedisTemplate.opsForZSet()
                    .size(QueueKeys.waitQueue(queueType))
                    .awaitSingle()

    suspend fun promoteUsers(queueType: String, limit: Long): Long {
        val keys = listOf(
                QueueKeys.allowQueue(queueType),
                QueueKeys.waitQueue(queueType),
                QueueKeys.ACTIVE_QUEUES,
                QueueKeys.admittedCount(queueType),
                QueueKeys.ADMISSION_QUOTA,
                QueueKeys.unconfirmedQueue(queueType),
                QueueKeys.admittedSeq(queueType)
        )

        // 만료 시각(expireAt)은 Lua 내부에서 마스터 시계(redis TIME)로 계산한다. 앱은 TTL만 전달
        val args = listOf(
                limit.toString(),
                tokenTtlMs.toString(),
                queueType,
                confirmTtlMs.toString()
        )

        val count = reactiveRedisTemplate.execute(SCHEDULE_PROMOTE_SCRIPT, keys, args)
                .next()
                .awaitSingle()

        if (count > 0) {
            admittedCounter.increment(count.toDouble())
        }

        return count
    }

    suspend fun enqueueOrAllow(
            queueType: String,
            userId: String
    ): Long {
        val keys = listOf(
                QueueKeys.allowQueue(queueType),
                QueueKeys.waitQueue(queueType),
                QueueKeys.registeredSeq(queueType),
                QueueKeys.ACTIVE_QUEUES,
                QueueKeys.ADMISSION_QUOTA,
                QueueKeys.unconfirmedQueue(queueType)
        )

        // 만료 시각(expireAt)은 Lua 내부에서 마스터 시계(redis TIME)로 계산한다. 앱은 TTL만 전달
        val args = listOf(
                userId,
                tokenTtlMs.toString(),
                queueType,
                confirmTtlMs.toString()
        )

        val code = reactiveRedisTemplate.execute(ENQUEUE_OR_ALLOW_SCRIPT, keys, args)
                .next()
                .awaitSingle()

        if (code == 1L) {
            admittedCounter.increment()
        }
        return code
    }

    // 토큰을 받으러 온 사용자의 자리를 확정하고 만료 시각(ms)을 반환한다. 만료됐거나 참가열에 없으면 null
    suspend fun confirmAdmission(queueType: String, userId: String): Long? {
        val keys = listOf(QueueKeys.allowQueue(queueType), QueueKeys.unconfirmedQueue(queueType))

        val (expireAt, firstConfirm) = reactiveRedisTemplate.execute(CONFIRM_ADMISSION_SCRIPT, keys, listOf(userId))
                .next()
                .awaitSingle()
                .map { it as Long }

        // 새로고침 등으로 토큰을 다시 받아도 한 사람은 한 번만 센다
        if (firstConfirm == 1L) {
            confirmedCounter.increment()
        }
        return expireAt.takeIf { it > 0L }
    }

    suspend fun cancelUser(queueType: String, userId: String): String {
        val keys = listOf(
                QueueKeys.waitQueue(queueType),
                QueueKeys.allowQueue(queueType),
                QueueKeys.ACTIVE_QUEUES,
                QueueKeys.unconfirmedQueue(queueType)
        )

        val args = listOf(userId, queueType)

        return reactiveRedisTemplate.execute(CANCEL_USER_SCRIPT, keys, args)
                .next()
                .awaitSingle()
    }

    suspend fun moveToTail(queueType: String, userId: String): Long {
        val keys = listOf(
                QueueKeys.waitQueue(queueType),
                QueueKeys.registeredSeq(queueType)
        )

        val args = listOf(userId)

        return reactiveRedisTemplate.execute(MOVE_TO_TAIL_SCRIPT, keys, args)
                .next()
                .awaitSingle()
    }

    // 순번과 번호는 같은 시점의 값이어야 하므로 스크립트 하나로 읽는다. 대기열에 없으면 null
    suspend fun findWaitPosition(queueType: String, userId: String): WaitPosition? {
        val keys = listOf(QueueKeys.waitQueue(queueType), QueueKeys.admittedCount(queueType))
        val (rank, seq, admittedThrough) = reactiveRedisTemplate.execute(FIND_WAIT_POSITION_SCRIPT, keys, listOf(userId))
                .next()
                .awaitSingle()
                .map { it as Long }

        return if (rank > 0) WaitPosition(rank, seq, admittedThrough) else null
    }

    suspend fun getAdmissionProgress(queueType: String): AdmissionProgress {
        val keys = listOf(QueueKeys.admittedSeq(queueType), QueueKeys.admittedCount(queueType))
        val (lastSeq, admittedThrough) = reactiveRedisTemplate.opsForValue().multiGet(keys).awaitSingle()

        return AdmissionProgress(lastSeq?.toLongOrNull() ?: 0L, admittedThrough?.toLongOrNull() ?: 0L)
    }

    // 참가열에 남아 있는지. 만료 판정을 마스터 시계(redis TIME) 기준으로 수행해 앱 서버 clock skew를 제거
    suspend fun isAdmitted(queueType: String, userId: String): Boolean {
        val keys = listOf(QueueKeys.allowQueue(queueType))

        // 0 또는 null = 만료 또는 미존재
        val expireAt = reactiveRedisTemplate.execute(CHECK_ALLOW_EXPIRED_SCRIPT, keys, listOf(userId))
                .next()
                .awaitSingleOrNull()

        return expireAt != null && expireAt > 0L
    }

    suspend fun getKnownQueues(): List<String> =
            reactiveRedisTemplate.opsForSet()
                    .members(QueueKeys.ACTIVE_QUEUES)
                    .collectList()
                    .awaitSingleOrNull()
                    ?: emptyList()
}
