package com.example.integrated.util

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.ObjectMapper
import io.lettuce.core.RedisCommandExecutionException
import io.lettuce.core.RedisException
import org.springframework.data.redis.RedisConnectionFailureException
import java.io.IOException


const val WAIT_QUEUE: String = ":user-queue:wait"
const val ALLOW_QUEUE: String = ":user-queue:allow"

const val UNCONFIRMED_QUEUE: String = ":user-queue:unconfirmed"

const val ACTIVE_QUEUE_KEY = "active-allow-queue"
const val SCHEDULING_KEY = "scheduling-key"

const val ADMITTED_COUNTER_KEY_PREFIX = "queue:admitted:"
const val ADMITTED_SEQ_KEY_PREFIX = "queue:admitted-seq:"

const val ADMISSION_QUOTA_KEY = "queue:admission-quota"

inline fun <reified T> ObjectMapper.readValueFromJson(json: String): T {
    return readValue(json, T::class.java)
}

fun isRedisUnavailable(e: Throwable): Boolean = when (e) {
    is RedisConnectionFailureException -> true
    is RedisCommandExecutionException -> e.message?.startsWith("NOREPLICAS") == true
    is RedisException -> true
    // 연결이 끊기는 순간 처리 중이던 명령은 Lettuce 예외가 아니라 IOException으로 끝난다. Jackson 예외도 IOException이라 제외한다
    is IOException -> e !is JsonProcessingException
    else -> e.cause?.let { isRedisUnavailable(it) } == true
}
