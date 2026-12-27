package com.example.integrated.queue.scheduler

import com.example.integrated.queue.repository.QueueKeys
import com.example.integrated.queue.repository.QueueRepository
import com.example.integrated.redis.RedisLeaseLock
import com.example.integrated.util.Loggable
import org.springframework.beans.factory.annotation.Value
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import java.util.concurrent.TimeUnit

@Component
class QueueScheduler(
        @Value("\${queue.scheduling.lock-lease-ms}")
        private val lockLeaseMs: Long,

        private val queueRepository: QueueRepository,
        private val redisLeaseLock: RedisLeaseLock
) : Loggable {

    @Scheduled(
            fixedDelayString = "\${queue.allow.interval-ms}",
            initialDelay = 5000
    )
    suspend fun scheduling() {
        redisLeaseLock.acquireLockAndRun(QueueKeys.SCHEDULING_LOCK, leaseTime = lockLeaseMs, timeUnit = TimeUnit.MILLISECONDS) {
            val quota = queueRepository.refillQuota(lockLeaseMs)
            promoteWaitingUsers(quota)
        }
    }

    private suspend fun promoteWaitingUsers(quota: Long) {
        val queues = queueRepository.getKnownQueues()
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
}
