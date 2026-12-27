package com.example.integrated.redis

import com.fasterxml.jackson.core.JsonProcessingException
import io.lettuce.core.RedisCommandExecutionException
import io.lettuce.core.RedisException
import org.springframework.data.redis.RedisConnectionFailureException
import java.io.IOException

fun isRedisUnavailable(e: Throwable): Boolean = when (e) {
    is RedisConnectionFailureException -> true
    is RedisCommandExecutionException -> e.message?.startsWith("NOREPLICAS") == true
    is RedisException -> true
    // 연결이 끊기는 순간 처리 중이던 명령은 Lettuce 예외가 아니라 IOException으로 끝난다. Jackson 예외도 IOException이라 제외한다
    is IOException -> e !is JsonProcessingException
    else -> e.cause?.let { isRedisUnavailable(it) } == true
}
