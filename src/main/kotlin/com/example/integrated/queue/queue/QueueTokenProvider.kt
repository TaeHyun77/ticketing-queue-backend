package com.example.integrated.queue.queue

import com.example.integrated.util.Loggable
import io.jsonwebtoken.ExpiredJwtException
import io.jsonwebtoken.JwtException
import io.jsonwebtoken.Jwts
import io.jsonwebtoken.security.Keys
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import java.nio.charset.StandardCharsets
import java.util.Date
import javax.crypto.SecretKey

// 대기열을 통과한 사용자의 입장 토큰을 발급하고 검증한다.
// 다른 서버가 대기열 서버를 호출하지 않고도 검사할 수 있도록 사용자, 대기열, 만료 시각을 토큰에 담는다.
@Component
class QueueTokenProvider(
    @Value("\${queue.token.secret}") secret: String
) : Loggable {

    companion object {
        private const val QUEUE_TYPE_CLAIM = "queueType"
    }

    // 키가 32바이트보다 짧으면 예외가 발생해 서버가 시작되지 않는다
    private val secretKey: SecretKey = Keys.hmacShaKeyFor(secret.toByteArray(StandardCharsets.UTF_8))

    // JWT의 만료 시각은 초 단위로 내림되므로 참가열보다 늦게 만료되지 않는다
    fun issue(queueType: String, userId: String, expireAtMs: Long): String =
        Jwts.builder()
            .subject(userId)
            .claim(QUEUE_TYPE_CLAIM, queueType)
            .expiration(Date(expireAtMs))
            .signWith(secretKey)
            .compact()

    fun isValid(token: String, queueType: String, userId: String): Boolean {
        // 빈 값은 JwtException이 아닌 IllegalArgumentException이 발생하므로 먼저 거른다
        if (token.isBlank()) return false

        return try {
            val claims = Jwts.parser().verifyWith(secretKey).build().parseSignedClaims(token).payload
            claims.subject == userId && claims[QUEUE_TYPE_CLAIM] == queueType
        } catch (e: ExpiredJwtException) {
            log.info { "입장 토큰 만료 : queueType=$queueType, userId=$userId" }
            false
        } catch (e: JwtException) {
            // 위조와 형식 오류는 급증하면 공격 신호이므로 만료와 구분한다. 토큰 값은 남기지 않는다
            log.warn { "잘못된 입장 토큰 : queueType=$queueType, userId=$userId, reason=${e.javaClass.simpleName}" }
            false
        }
    }
}
