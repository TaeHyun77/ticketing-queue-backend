package com.example.integrated.redis

import com.example.integrated.util.Loggable
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.springframework.data.redis.core.ReactiveRedisTemplate
import org.springframework.stereotype.Component
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.coroutines.cancellation.CancellationException

// SET NX PX 기반 단발 락 유틸.
// 정합성은 승격 Lua의 원자성이 보장하므로, 이 락은 "lease 구간당 클러스터 전체에서 1회만 실행"시켜
// N개 서버의 중복 실행과 그로 인한 promote 팬아웃 증폭을 억제하기 위한 용도다.
@Component
class RedisLockUtil(
        private val reactiveRedisTemplate: ReactiveRedisTemplate<String, String>
) : Loggable {

    // 락 획득에 성공하면 block 을 실행하고, 실패 시 대기 없이 즉시 null 을 반환한다.
    // 실행 후 락을 해제하지 않고 lease 만료로만 풀리게 둔다 — 즉시 해제하면 스케줄 위상이 다른 서버가
    // 같은 주기 안에 재획득해 실행 횟수가 서버 수만큼 늘어난다. 따라서 leaseTime 이 실행 간 최소 간격이 된다.
    // block 이 leaseTime 을 초과하면 이중 실행이 가능하나, 승격 로직이 멱등이라 무해하다.
    suspend fun <T> acquireLockAndRun(
            key: String,
            leaseTime: Long,
            timeUnit: TimeUnit = TimeUnit.MILLISECONDS,
            block: suspend () -> T
    ): T? {
        val acquired = try {
            reactiveRedisTemplate.opsForValue()
                    .setIfAbsent(key, "1", Duration.ofMillis(timeUnit.toMillis(leaseTime)))
                    .awaitSingleOrNull() ?: false
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.error { "Lock 획득 중 예외 발생 - key: $key, ${e.message}" }
            return null
        }

        if (!acquired) {
            log.debug { "Lock 획득 실패 - key: $key" }
            return null
        }

        return block()
    }
}
