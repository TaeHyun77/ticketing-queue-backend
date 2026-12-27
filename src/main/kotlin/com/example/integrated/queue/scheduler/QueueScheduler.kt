package com.example.integrated.queue.scheduler

import com.example.integrated.queue.repository.ACTIVE_QUEUE_KEY
import com.example.integrated.queue.repository.QueueRepository
import com.example.integrated.queue.repository.SCHEDULING_KEY
import com.example.integrated.redis.RedisLeaseLock
import com.example.integrated.util.Loggable
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.springframework.beans.factory.annotation.Value
import org.springframework.data.redis.core.ReactiveRedisTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import java.util.concurrent.TimeUnit

@Component
class QueueScheduler(
        @Value("\${queue.scheduling.lock-lease-ms}")
        private val lockLeaseMs: Long,

        private val queueRepository: QueueRepository,
        private val redisLeaseLock: RedisLeaseLock,
        private val reactiveRedisTemplate: ReactiveRedisTemplate<String, String>,
) : Loggable {

    @Scheduled(
            fixedDelayString = "\${queue.allow.interval-ms}",
            initialDelay = 5000
    )
    suspend fun scheduling() {
        redisLeaseLock.acquireLockAndRun(SCHEDULING_KEY, leaseTime = lockLeaseMs, timeUnit = TimeUnit.MILLISECONDS) {
            val quota = queueRepository.refillQuota(lockLeaseMs)
            promoteWaitingUsers(quota)
        }
    }

    private suspend fun promoteWaitingUsers(quota: Long) {
        val queues = getKnownQueues()
                .map { it to queueRepository.countWaitingUsers(it) }
                .sortedBy { (_, waitingCount) -> waitingCount }
        var remaining = quota

        queues.forEachIndexed { index, (queueType, _) ->
            val remainingQueues = queues.size - index
            val limit = (remaining + remainingQueues - 1) / remainingQueues

            try {
                val count = queueRepository.promoteUsers(queueType, limit)
                remaining -= count
                if (count > 0L) {
                    log.info { "$queueType 허용열로 이동한 사용자 : $count" }
                }
            } catch (e: Exception) {
                log.error(e) { "스케줄링 중 예외 발생 - ${e.message}" }
            }
        }
    }

    suspend fun getKnownQueues(): List<String> {
        return reactiveRedisTemplate.opsForSet()
                .members(ACTIVE_QUEUE_KEY)
                .collectList()
                .awaitSingleOrNull()
                ?: emptyList()
    }
}
