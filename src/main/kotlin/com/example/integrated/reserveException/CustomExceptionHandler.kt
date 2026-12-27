package com.example.integrated.reserveException

import com.example.integrated.util.Loggable
import com.example.integrated.util.isRedisUnavailable
import io.lettuce.core.RedisCommandTimeoutException
import io.lettuce.core.RedisConnectionException
import org.springframework.data.redis.RedisConnectionFailureException
import org.springframework.data.redis.RedisSystemException
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.ControllerAdvice
import org.springframework.web.bind.annotation.ExceptionHandler

@ControllerAdvice
class CustomExceptionHandler : Loggable {

    @ExceptionHandler(ReserveException::class)
    fun handleReserveException(ex: ReserveException): ResponseEntity<ErrorCodeDto> =
        ErrorCodeDto.Companion.toException(ex)

    @ExceptionHandler(
        RedisCommandTimeoutException::class,
        RedisConnectionException::class,
        RedisConnectionFailureException::class
    )
    fun handleRedisException(ex: Exception): ResponseEntity<ErrorCodeDto> {
        log.warn { "Redis 연결 실패 (failover 가능성): ${ex.message}" }

        return redisUnavailableResponse()
    }

    // 일시 장애가 아닌 오류는 503으로 가리지 않고 그대로 전파해 500을 유지한다
    @ExceptionHandler(RedisSystemException::class)
    fun handleRedisSystemException(ex: RedisSystemException): ResponseEntity<ErrorCodeDto> {
        if (!isRedisUnavailable(ex)) {
            throw ex
        }

        log.warn { "Redis 연결 실패 (failover 가능성): ${ex.mostSpecificCause.message}" }

        return redisUnavailableResponse()
    }

    private fun redisUnavailableResponse(): ResponseEntity<ErrorCodeDto> {
        val errorCode = ErrorCode.REDIS_UNAVAILABLE
        return ResponseEntity
            .status(HttpStatus.SERVICE_UNAVAILABLE)
            .header("Retry-After", "3")
            .body(
                ErrorCodeDto(
                    code = errorCode.errorCode,
                    message = errorCode.message,
                    detail = null
                )
            )
    }
}
