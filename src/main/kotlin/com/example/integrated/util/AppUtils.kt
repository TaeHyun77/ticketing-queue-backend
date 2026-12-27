package com.example.integrated.util

import com.fasterxml.jackson.databind.ObjectMapper
import io.lettuce.core.RedisCommandExecutionException
import io.lettuce.core.RedisException
import org.springframework.data.redis.RedisConnectionFailureException


const val WAIT_QUEUE: String = ":user-queue:wait"
const val ALLOW_QUEUE: String = ":user-queue:allow"

// 입장했지만 아직 토큰을 받지 않은 사용자. 점수는 확인 마감 시각이며, 지나면 참가열의 자리를 회수한다
const val UNCONFIRMED_QUEUE: String = ":user-queue:unconfirmed"

const val CHANNEL_NAME = "queueing_system"
const val ACTIVE_QUEUE_KEY = "active-allow-queue"
const val SCHEDULING_KEY = "scheduling-key"

// 큐별 누적 승격 카운터(절대 커서). 실제 키는 "queue:admitted:{queueType}", TTL 없이 영구 보존된다.
const val ADMITTED_COUNTER_KEY_PREFIX = "queue:admitted:"

// 다음 주기까지 더 입장시킬 수 있는 인원. 모든 공연의 승격과 바로 입장이 함께 차감한다
const val ADMISSION_QUOTA_KEY = "queue:admission-quota"

inline fun <reified T> ObjectMapper.readValueFromJson(json: String): T {
    return readValue(json, T::class.java)
}

/* Redis를 잠시 쓸 수 없어 생긴 오류인지 판단한다. ReactiveRedisTemplate은 Lettuce 예외를 감싸므로 cause까지 확인한다.
 * failover 장애 주입 실험에서 실측된 일시 장애 케이스만 해당한다.
 * - NOREPLICAS : min-replicas-to-write 발동 (failover 유실 창 보호 동작)
 * - 그 외 RedisException : Connection closed, Currently not connected, 시간 초과 등 연결 상태 오류
 * NOREPLICAS가 아닌 명령 실행 오류(WRONGTYPE, 스크립트 버그 등)는 일시 장애가 아니므로 포함하지 않는다.
 */
fun isRedisUnavailable(e: Throwable): Boolean = when (e) {
    is RedisConnectionFailureException -> true
    is RedisCommandExecutionException -> e.message?.startsWith("NOREPLICAS") == true
    is RedisException -> true
    else -> e.cause?.let { isRedisUnavailable(it) } == true
}
