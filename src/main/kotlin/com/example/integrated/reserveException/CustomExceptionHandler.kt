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
import org.springframework.web.bind.support.WebExchangeBindException
import org.springframework.web.server.ServerWebInputException

@ControllerAdvice
class CustomExceptionHandler : Loggable {

    @ExceptionHandler(ReserveException::class)
    fun handleReserveException(ex: ReserveException): ResponseEntity<ErrorCodeDto> =
        ResponseEntity.status(ex.status).body(ErrorCodeDto.from(ex))

    // 검증 실패, 빠진 값, 읽을 수 없는 JSON처럼 요청 형식이 잘못된 경우. 입력값은 로그에 남기지 않는다
    @ExceptionHandler(ServerWebInputException::class)
    fun handleInvalidInput(ex: ServerWebInputException): ResponseEntity<ErrorCodeDto> {
        val fieldError = (ex as? WebExchangeBindException)?.fieldError
        log.info { "잘못된 요청 : field=${fieldError?.field}, reason=${ex.reason}" }

        val body = ErrorCodeDto.from(ErrorCode.INVALID_INPUT)
        // 화면은 message만 보여 주므로, 검증 어노테이션에 적은 메시지가 있으면 그 메시지를 넣는다
        return ResponseEntity.badRequest().body(body.copy(message = fieldError?.defaultMessage ?: body.message))
    }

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

    private fun redisUnavailableResponse(): ResponseEntity<ErrorCodeDto> =
        ResponseEntity
            .status(HttpStatus.SERVICE_UNAVAILABLE)
            .header("Retry-After", "3")
            .body(ErrorCodeDto.from(ErrorCode.REDIS_UNAVAILABLE))
}
