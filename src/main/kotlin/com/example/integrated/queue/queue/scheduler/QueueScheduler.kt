package com.example.integrated.queue.queue.scheduler

import com.example.integrated.redis.RedisLockUtil
import com.example.integrated.util.ACTIVE_QUEUE_KEY
import com.example.integrated.util.Loggable
import com.example.integrated.util.SCHEDULING_KEY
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

        private val queueSchedulerService: QueueSchedulerService,
        private val redisLockUtil: RedisLockUtil,
        private val reactiveRedisTemplate: ReactiveRedisTemplate<String, String>,
) : Loggable {

    @Scheduled(
            fixedDelayString = "\${queue.allow.interval-ms}",
            initialDelay = 5000
    )
    suspend fun scheduling() {
        redisLockUtil.acquireLockAndRun(SCHEDULING_KEY, leaseTime = lockLeaseMs, timeUnit = TimeUnit.MILLISECONDS) {
            // 대기자가 없어도 채워 두어야 새로 온 사용자가 기다리지 않고 바로 입장할 수 있다
            // 락의 lease가 주기 사이의 최소 간격이므로, 정상일 때는 앞 주기에 입장한 인원이 여기에 걸리지 않는다
            val quota = queueSchedulerService.refillQuota(lockLeaseMs)
            promoteWaitingUsers(quota)
        }
    }

    // 여러 공연에 대기자가 있으면 입장 인원을 똑같이 나눈다
    // 대기자가 적은 공연부터 배정하므로, 다 쓰지 못한 몫은 대기자가 많은 공연으로 넘어간다
    private suspend fun promoteWaitingUsers(quota: Long) {
        val queues = getKnownQueues()
                .map { it to queueSchedulerService.countWaitingUsers(it) }
                .sortedBy { (_, waitingCount) -> waitingCount }
        var remaining = quota

        queues.forEachIndexed { index, (queueType, _) ->
            val remainingQueues = queues.size - index
            // 인원이 공연 수보다 적을 때 앞선 공연이 0명을 배정받지 않도록 올림한다
            val limit = (remaining + remainingQueues - 1) / remainingQueues

            try {
                val count = queueSchedulerService.promoteUsers(queueType, limit)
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
