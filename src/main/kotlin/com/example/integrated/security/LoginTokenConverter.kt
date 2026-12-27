package com.example.integrated.security

import com.example.integrated.util.Loggable
import io.jsonwebtoken.ExpiredJwtException
import io.jsonwebtoken.JwtException
import io.jsonwebtoken.JwtParser
import io.jsonwebtoken.Jwts
import io.jsonwebtoken.security.Keys
import org.springframework.beans.factory.annotation.Value
import org.springframework.http.HttpHeaders
import org.springframework.http.server.reactive.ServerHttpRequest
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken
import org.springframework.security.core.Authentication
import org.springframework.security.web.server.authentication.ServerAuthenticationConverter
import org.springframework.stereotype.Component
import org.springframework.web.server.ServerWebExchange
import reactor.core.publisher.Mono
import java.nio.charset.StandardCharsets

// 예약 서버가 발급한 로그인 토큰으로 요청한 사용자를 확인한다.
// 같은 키로 서명만 검사하고 예약 서버를 호출하지 않으므로, 오픈 순간의 요청이 예약 서버로 넘어가지 않는다.
@Component
class LoginTokenConverter(
    @Value("\${login.token.secret}") secret: String
) : ServerAuthenticationConverter, Loggable {

    companion object {
        private const val BEARER_PREFIX = "Bearer "
        private const val LOGIN_TOKEN_COOKIE = "accessToken"
        private const val STREAM_PATH = "/queue/stream"
        private const val USERNAME_CLAIM = "username"
        private const val CATEGORY_CLAIM = "category"
        private const val ACCESS_CATEGORY = "access"

        // 예약 서버가 발급하는 refresh 토큰의 유효 시간. 이 시간이 지나면 로그인도 끝난 것으로 본다
        private const val LOGIN_SESSION_SECONDS = 24 * 60 * 60L
    }

    // 키가 32바이트보다 짧으면 예외가 발생해 서버가 시작되지 않는다
    private val key = Keys.hmacShaKeyFor(secret.toByteArray(StandardCharsets.UTF_8))
    private val parser: JwtParser = Jwts.parser().verifyWith(key).build()

    // 10분 넘게 기다린 사람은 로그인 토큰이 만료돼 있다. 서버가 재시작돼 모두 다시 연결할 때 토큰까지 갱신하면
    // 그 요청이 예약 서버로 몰리므로, 본인의 순번을 받기만 하는 SSE는 만료된 토큰도 받는다
    private val streamParser: JwtParser = Jwts.parser().verifyWith(key).clockSkewSeconds(LOGIN_SESSION_SECONDS).build()

    // 토큰이 없거나 쓸 수 없으면 빈 값을 돌려줘, 로그인하지 않은 요청으로 거절되게 한다
    override fun convert(exchange: ServerWebExchange): Mono<Authentication> =
        Mono.justOrEmpty(findUserId(exchange.request))
            .map { UsernamePasswordAuthenticationToken.authenticated(it, null, emptyList()) }

    private fun findToken(request: ServerHttpRequest): String? {
        val header = request.headers.getFirst(HttpHeaders.AUTHORIZATION)
        if (header?.startsWith(BEARER_PREFIX) == true) {
            return header.removePrefix(BEARER_PREFIX)
        }

        // EventSource는 헤더를 보낼 수 없으므로 SSE만 쿠키로 확인한다.
        // 상태를 바꾸는 요청까지 쿠키로 받으면 꺼 둔 CSRF 검사가 필요해진다
        if (request.path.value() == STREAM_PATH) {
            return request.cookies.getFirst(LOGIN_TOKEN_COOKIE)?.value
        }
        return null
    }

    private fun findUserId(request: ServerHttpRequest): String? {
        val token = findToken(request)
        // 빈 값은 JwtException이 아닌 IllegalArgumentException이 발생하므로 먼저 거른다
        if (token.isNullOrBlank()) return null

        val tokenParser = if (request.path.value() == STREAM_PATH) streamParser else parser
        return try {
            val claims = tokenParser.parseSignedClaims(token).payload
            // refresh 토큰도 같은 키로 서명되므로 access 토큰만 받는다
            if (claims[CATEGORY_CLAIM] == ACCESS_CATEGORY) claims[USERNAME_CLAIM] as? String else null
        } catch (e: ExpiredJwtException) {
            log.info { "로그인 토큰 만료" }
            null
        } catch (e: JwtException) {
            // 위조와 형식 오류는 급증하면 공격 신호이므로 만료와 구분한다. 토큰 값은 남기지 않는다
            log.warn { "잘못된 로그인 토큰 : reason=${e.javaClass.simpleName}" }
            null
        }
    }
}
