package com.example.integrated

import com.example.integrated.queue.queue.QueueController
import com.example.integrated.queue.queue.QueueService
import com.example.integrated.queue.sse.SseEventController
import com.example.integrated.queue.sse.SseEventService
import com.example.integrated.security.LoginTokenConverter
import com.example.integrated.security.SecurityConfig
import io.jsonwebtoken.Jwts
import io.jsonwebtoken.security.Keys
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.mockito.ArgumentMatchers.any
import org.mockito.ArgumentMatchers.eq
import org.mockito.BDDMockito.given
import org.mockito.Mockito.verify
import org.mockito.Mockito.verifyNoInteractions
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest
import org.springframework.context.annotation.Import
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpMethod
import org.springframework.http.MediaType
import org.springframework.http.codec.ServerSentEvent
import org.springframework.http.server.reactive.ServerHttpResponse
import org.springframework.mock.http.server.reactive.MockServerHttpResponse
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.test.web.reactive.server.WebTestClient
import reactor.core.publisher.Flux
import java.util.Date

@WebFluxTest(
    controllers = [QueueController::class, SseEventController::class],
    properties = ["SERVER_NAME=test", "login.token.secret=login-token-secret-for-test-0123456789"]
)
@Import(SecurityConfig::class, LoginTokenConverter::class)
class LoginAuthenticationTest(@Autowired private val client: WebTestClient) {

    @MockitoBean
    private lateinit var queueService: QueueService

    @MockitoBean
    private lateinit var sseEventService: SseEventService

    companion object {
        private const val HOUR_MS = 60 * 60 * 1000L
    }

    private val queueType = "performance_1"
    private val bodyWithOtherUser = """{"queueType":"$queueType","userId":"user2"}"""

    @ParameterizedTest
    @CsvSource(
        "POST, /queue/register",
        "GET, /queue/create/cookie?queueType=performance_1&userId=user1",
        "POST, /queue/isValidateToken",
        "POST, /queue/cancel",
        "POST, /queue/move-to-tail",
        "GET, /queue/stream?queueType=performance_1&userId=user1"
    )
    fun `로그인 토큰이 없으면 거절한다`(method: String, uri: String) {
        client.method(HttpMethod.valueOf(method)).uri(uri)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(bodyWithOtherUser)
            .exchange()
            .expectStatus().isUnauthorized
            // 이 헤더가 있으면 브라우저가 로그인 창을 띄운다
            .expectHeader().doesNotExist(HttpHeaders.WWW_AUTHENTICATE)
            .expectBody().jsonPath("$.code").isEqualTo("LOGIN_REQUIRED")

        verifyNoInteractions(queueService, sseEventService)
    }

    @Test
    fun `요청에 다른 사용자를 넣어도 로그인한 사용자로 처리한다`(): Unit = runBlocking {
        given(queueService.cancelUser(queueType, "user1")).willReturn(true)

        client.post().uri("/queue/cancel")
            .headers { it.setBearerAuth(token()) }
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(bodyWithOtherUser)
            .exchange()
            .expectStatus().isOk
            .expectBody(Boolean::class.java).isEqualTo(true)

        client.get().uri("/queue/create/cookie?queueType=$queueType&userId=user2")
            .headers { it.setBearerAuth(token()) }
            .exchange()
            .expectStatus().isOk

        verify(queueService).cancelUser(queueType, "user1")
        // eq()와 any()는 null을 반환해 Kotlin 함수에 그대로 넘길 수 없으므로 대신 넘길 값을 둔다
        verify(queueService).issueAccessTokenCookie(
            eq(queueType) ?: "", eq("user1") ?: "", any(ServerHttpResponse::class.java) ?: MockServerHttpResponse()
        )
    }

    @Test
    fun `쓸 수 없는 토큰은 거절한다`() {
        val unusable = mapOf(
            "만료" to token(expiresInMs = -1_000),
            "다른 키로 서명" to token(secret = "another-token-secret-for-test-0123456789"),
            "refresh 토큰" to token(category = "refresh"),
            "사용자 없음" to token(username = null),
            "JWT가 아님" to "not-a-jwt",
            "빈 값" to " "
        )

        unusable.forEach { (reason, token) ->
            client.post().uri("/queue/cancel")
                .header(HttpHeaders.AUTHORIZATION, "Bearer $token")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(bodyWithOtherUser)
                .exchange()
                .expectStatus().value { check(it == 401) { "$reason : status=$it" } }
        }

        verifyNoInteractions(queueService)
    }

    @Test
    fun `쿠키의 로그인 토큰은 SSE에서만 받는다`() {
        given(sseEventService.streamQueueEvents(queueType, "user1"))
            .willReturn(Flux.just(ServerSentEvent.builder("{}").event("update").build()))

        client.get().uri("/queue/stream?queueType=$queueType&userId=user2")
            .cookie("accessToken", token())
            .exchange()
            .expectStatus().isOk
        verify(sseEventService).streamQueueEvents(queueType, "user1")

        // 다른 사이트가 사용자의 쿠키를 이용해 취소시키지 못해야 한다
        client.post().uri("/queue/cancel")
            .cookie("accessToken", token())
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(bodyWithOtherUser)
            .exchange()
            .expectStatus().isUnauthorized
        verifyNoInteractions(queueService)
    }

    // 갱신을 요구하면 서버가 재시작됐을 때 오래 기다린 사람들의 갱신 요청이 예약 서버로 몰린다
    @Test
    fun `SSE는 만료된 로그인 토큰도 받는다`() {
        given(sseEventService.streamQueueEvents(queueType, "user1"))
            .willReturn(Flux.just(ServerSentEvent.builder("{}").event("update").build()))

        fun status(path: String, token: String): Int = client.get().uri("$path?queueType=$queueType")
            .headers { it.setBearerAuth(token) }
            .exchange()
            .returnResult(String::class.java).status.value()

        val expired = token(expiresInMs = -HOUR_MS)
        check(status("/queue/stream", expired) == 200) { "만료된 토큰을 거절함" }
        check(status("/queue/stream", token(expiresInMs = -25 * HOUR_MS)) == 401) { "로그인이 끝난 토큰을 받음" }
        check(status("/queue/stream", token(secret = "another-token-secret-for-test-0123456789")) == 401) { "위조한 토큰을 받음" }
        // 자리를 확정하는 요청이므로 조회(GET)여도 만료된 토큰을 받지 않는다
        check(status("/queue/create/cookie", expired) == 401) { "만료된 토큰으로 입장 토큰을 발급함" }
    }

    // 개발 환경의 화면은 주소가 달라서, 막히면 로그인한 사용자도 등록할 수 없고 401을 읽어 토큰을 갱신하지도 못한다
    @Test
    fun `다른 주소에서 연 화면도 사전 요청과 401 응답을 받을 수 있다`() {
        val origin = "http://localhost:3000"
        // 주소를 비교해 다른 출처인지 판단하므로 전체 주소로 요청한다
        val uri = "http://localhost:8079/queue/register"

        client.options().uri(uri)
            .header(HttpHeaders.ORIGIN, origin)
            .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .header(HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS, "authorization,content-type")
            .exchange()
            .expectStatus().isOk
            .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, origin)

        client.post().uri(uri)
            .header(HttpHeaders.ORIGIN, origin)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(bodyWithOtherUser)
            .exchange()
            .expectStatus().isUnauthorized
            .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, origin)
    }

    // 예약 서버가 발급하는 로그인 토큰과 같은 형식
    private fun token(
        username: String? = "user1",
        category: String = "access",
        expiresInMs: Long = 600_000,
        secret: String = "login-token-secret-for-test-0123456789"
    ): String = Jwts.builder()
        .claim("username", username)
        .claim("category", category)
        .expiration(Date(System.currentTimeMillis() + expiresInMs))
        .signWith(Keys.hmacShaKeyFor(secret.toByteArray()))
        .compact()
}
