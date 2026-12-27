package com.example.integrated.redis

import com.example.integrated.util.Loggable
import kotlinx.coroutines.reactor.awaitSingleOrNull
import org.springframework.data.redis.core.ReactiveRedisTemplate
import org.springframework.stereotype.Component
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.coroutines.cancellation.CancellationException

@Component
class RedisLeaseLock(
        private val reactiveRedisTemplate: ReactiveRedisTemplate<String, String>
) : Loggable {

    // 실행한 뒤에도 락을 풀지 않고 만료되게 둔다. 바로 풀면 다른 서버가 같은 주기에 또 실행해 실행 횟수가 최대 서버 수만큼 늘어난다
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
