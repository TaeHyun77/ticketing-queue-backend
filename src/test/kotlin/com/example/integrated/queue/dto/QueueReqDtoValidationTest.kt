package com.example.integrated.queue.dto

import com.example.integrated.queue.controller.QueueController
import com.example.integrated.queue.service.QueueService
import com.example.integrated.security.LoginTokenConverter
import com.example.integrated.security.SecurityConfig
import io.jsonwebtoken.Jwts
import io.jsonwebtoken.security.Keys
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.BDDMockito.given
import org.mockito.Mockito.verifyNoInteractions
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest
import org.springframework.context.annotation.Import
import org.springframework.http.MediaType
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.test.web.reactive.server.WebTestClient
import java.util.Date

@WebFluxTest(
    controllers = [QueueController::class],
    properties = ["SERVER_NAME=test", "login.token.secret=login-token-secret-for-test-0123456789"]
)
@Import(SecurityConfig::class, LoginTokenConverter::class)
class QueueReqDtoValidationTest(@Autowired private val client: WebTestClient) {

    @MockitoBean
    private lateinit var queueService: QueueService

    private val loginToken = Jwts.builder()
        .claim("username", "user1")
        .claim("category", "access")
        .expiration(Date(System.currentTimeMillis() + 600_000))
        .signWith(Keys.hmacShaKeyFor("login-token-secret-for-test-0123456789".toByteArray()))
        .compact()

    @ParameterizedTest
    @ValueSource(strings = ["register", "isValidateToken", "cancel", "move-to-tail"])
    fun `대기열 이름이 잘못되면 서비스를 실행하지 않고 거절한다`(api: String) {
        val tooLong = "a".repeat(51)
        val expectedMessages = mapOf(
            """{"queueType":""}""" to "대기열 이름을 입력해 주세요.",
            """{"queueType":" "}""" to "대기열 이름을 입력해 주세요.",
            """{"queueType":"$tooLong"}""" to "대기열 이름은 50자 이하로 입력해 주세요.",
            """{"queueType":null}""" to "입력값이 올바르지 않습니다.",
            "{}" to "입력값이 올바르지 않습니다.",
            "{" to "입력값이 올바르지 않습니다."
        )

        expectedMessages.forEach { (body, message) ->
            post(api, body)
                .expectStatus().isBadRequest
                .expectBody()
                .jsonPath("$.code").isEqualTo("INVALID_INPUT")
                .jsonPath("$.message").isEqualTo(message)
        }
        verifyNoInteractions(queueService)
    }

    @Test
    fun `공연 ID가 가장 긴 대기열 이름도 받는다`(): Unit = runBlocking {
        val queueType = "performance_${Long.MAX_VALUE}"
        given(queueService.cancelUser(queueType, "user1")).willReturn(true)

        post("cancel", """{"queueType":"$queueType"}""")
            .expectStatus().isOk
            .expectBody(Boolean::class.java).isEqualTo(true)
    }

    private fun post(api: String, body: String): WebTestClient.ResponseSpec =
        client.post().uri("/queue/$api")
            .headers { it.setBearerAuth(loginToken) }
            .header("X-Queue-Token", "queue-token")
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(body)
            .exchange()
}
