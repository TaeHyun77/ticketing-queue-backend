package com.example.integrated.queue.queue.scheduler

import com.example.integrated.queue.queue.dto.QueueChangePayload
import com.example.integrated.redis.pubsub.RedisPublisher
import com.example.integrated.util.ACTIVE_QUEUE_KEY
import com.example.integrated.util.ADMISSION_QUOTA_KEY
import com.example.integrated.util.ADMITTED_COUNTER_KEY_PREFIX
import com.example.integrated.util.ALLOW_QUEUE
import com.example.integrated.util.CHANNEL_NAME
import com.example.integrated.util.UNCONFIRMED_QUEUE
import com.example.integrated.util.WAIT_QUEUE
import com.example.integrated.util.Loggable
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.reactor.awaitSingle
import org.springframework.beans.factory.annotation.Value
import org.springframework.core.io.ClassPathResource
import org.springframework.data.redis.core.ReactiveRedisTemplate
import org.springframework.data.redis.core.script.RedisScript
import org.springframework.stereotype.Service

@Service
class QueueSchedulerService(
        @Value("\${queue.allow.max-capacity}")
        private val maxCapacity: Long,

        @Value("\${queue.allow.max-per-interval}")
        private val maxPerInterval: Long,

        @Value("\${queue.allow.token-ttl-ms}")
        private val tokenTtlMs: Long,

        @Value("\${queue.allow.confirm-ttl-ms}")
        private val confirmTtlMs: Long,

        private val reactiveRedisTemplate: ReactiveRedisTemplate<String, String>,
        private val redisPublisher: RedisPublisher,
        private val objectMapper: ObjectMapper,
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

        private val SCHEDULE_PROMOTE_SCRIPT: RedisScript<String> = RedisScript.of(
                ClassPathResource("scripts/schedule-promote.lua"),
                String::class.java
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

        const val EVENT_PROMOTE = "promote"
    }

    // 입장한 인원과 그중 토큰을 받은 인원. 확인 시간이 지난 뒤에도 남는 차이가 입장하고 나타나지 않은 인원이다
    private val admittedCounter = meterRegistry.counter("queue.admission.admitted")
    private val confirmedCounter = meterRegistry.counter("queue.admission.confirmed")

    // 다음 주기까지 입장시킬 수 있는 인원을 정하고 반환한다. 최근 intervalMs 동안 입장한 인원은 주기당 상한에서 뺀다
    suspend fun refillQuota(intervalMs: Long): Long =
            reactiveRedisTemplate.execute(
                    REFILL_QUOTA_SCRIPT,
                    listOf(ACTIVE_QUEUE_KEY, ADMISSION_QUOTA_KEY),
                    listOf(maxCapacity.toString(), maxPerInterval.toString(), ALLOW_QUEUE, intervalMs.toString(), tokenTtlMs.toString(), UNCONFIRMED_QUEUE)
            )
                    .next()
                    .awaitSingle()

    suspend fun countWaitingUsers(queueType: String): Long =
            reactiveRedisTemplate.opsForZSet()
                    .size("$queueType$WAIT_QUEUE")
                    .awaitSingle()

    suspend fun promoteUsers(queueType: String, limit: Long): Long {
        val keys = listOf(
                "$queueType$ALLOW_QUEUE",
                "$queueType$WAIT_QUEUE",
                ACTIVE_QUEUE_KEY,
                "$ADMITTED_COUNTER_KEY_PREFIX$queueType",
                ADMISSION_QUOTA_KEY,
                "$queueType$UNCONFIRMED_QUEUE"
        )

        // 만료 시각(expireAt)은 Lua 내부에서 마스터 시계(redis TIME)로 계산한다. 앱은 TTL만 전달한다.
        val args = listOf(
                limit.toString(),
                tokenTtlMs.toString(),
                queueType,
                confirmTtlMs.toString()
        )

        val raw = reactiveRedisTemplate.execute(SCHEDULE_PROMOTE_SCRIPT, keys, args)
                .next()
                .awaitSingle()

        val result = objectMapper.readValue<PromoteResult>(raw)

        if (result.count > 0) {
            admittedCounter.increment(result.count.toDouble())

            val payload = objectMapper.writeValueAsString(
                    QueueChangePayload(
                            queueType = queueType,
                            event = EVENT_PROMOTE,
                            ids = result.ids.toSet(),
                            admittedThrough = result.admittedThrough,
                            emitTs = System.currentTimeMillis()
                    )
            )
            redisPublisher.publish(CHANNEL_NAME, payload)
        }

        return result.count
    }

    suspend fun enqueueOrAllow(
            queueType: String,
            userId: String
    ): Long {
        val keys = listOf(
                "$queueType$ALLOW_QUEUE",
                "$queueType$WAIT_QUEUE",
                "queue:seq:$queueType",
                ACTIVE_QUEUE_KEY,
                ADMISSION_QUOTA_KEY,
                "$queueType$UNCONFIRMED_QUEUE"
        )

        // 만료 시각(expireAt)은 Lua 내부에서 마스터 시계(redis TIME)로 계산한다. 앱은 TTL만 전달한다.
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
        val keys = listOf("$queueType$ALLOW_QUEUE", "$queueType$UNCONFIRMED_QUEUE")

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
                "$queueType$WAIT_QUEUE",
                "$queueType$ALLOW_QUEUE",
                ACTIVE_QUEUE_KEY,
                "$queueType$UNCONFIRMED_QUEUE"
        )

        val args = listOf(userId, queueType)

        return reactiveRedisTemplate.execute(CANCEL_USER_SCRIPT, keys, args)
                .next()
                .awaitSingle()
    }

    suspend fun moveToTail(queueType: String, userId: String): Long {
        val keys = listOf(
                "$queueType$WAIT_QUEUE",
                "queue:seq:$queueType"
        )

        val args = listOf(userId)

        return reactiveRedisTemplate.execute(MOVE_TO_TAIL_SCRIPT, keys, args)
                .next()
                .awaitSingle()
    }

    private data class PromoteResult(val count: Long, val ids: List<String>, val admittedThrough: Long = 0)
}
