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

        private const val LOGIN_SESSION_SECONDS = 24 * 60 * 60L
    }

    private val key = Keys.hmacShaKeyFor(secret.toByteArray(StandardCharsets.UTF_8))
    private val parser: JwtParser = Jwts.parser().verifyWith(key).build()

    // 순번을 받기만 하는 SSE는 만료된 토큰도 받는다. 대기자가 한꺼번에 다시 연결할 때 토큰 갱신이 예약 서버로 몰리지 않게 하기 위해서다
    private val streamParser: JwtParser = Jwts.parser().verifyWith(key).clockSkewSeconds(LOGIN_SESSION_SECONDS).build()

    override fun convert(exchange: ServerWebExchange): Mono<Authentication> =
        Mono.justOrEmpty(findUserId(exchange.request))
            .map { UsernamePasswordAuthenticationToken.authenticated(it, null, emptyList()) }

    private fun findToken(request: ServerHttpRequest): String? {
        val header = request.headers.getFirst(HttpHeaders.AUTHORIZATION)
        if (header?.startsWith(BEARER_PREFIX) == true) {
            return header.removePrefix(BEARER_PREFIX)
        }

        if (request.path.value() == STREAM_PATH) {
            return request.cookies.getFirst(LOGIN_TOKEN_COOKIE)?.value
        }
        return null
    }

    private fun findUserId(request: ServerHttpRequest): String? {
        val token = findToken(request)
        if (token.isNullOrBlank()) return null

        val tokenParser = if (request.path.value() == STREAM_PATH) streamParser else parser
        return try {
            val claims = tokenParser.parseSignedClaims(token).payload
            if (claims[CATEGORY_CLAIM] == ACCESS_CATEGORY) claims[USERNAME_CLAIM] as? String else null
        } catch (e: ExpiredJwtException) {
            log.info { "로그인 토큰 만료" }
            null
        } catch (e: JwtException) {
            log.warn { "잘못된 로그인 토큰 : reason=${e.javaClass.simpleName}" }
            null
        }
    }
}
