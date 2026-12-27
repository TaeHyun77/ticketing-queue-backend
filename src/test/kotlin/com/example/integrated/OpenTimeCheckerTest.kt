package com.example.integrated

import com.example.integrated.queue.queue.OpenTimeChecker
import com.example.integrated.reserveException.ErrorCode
import com.example.integrated.reserveException.ReserveException
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertDoesNotThrow
import org.junit.jupiter.api.assertThrows
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.web.reactive.function.client.ClientResponse
import org.springframework.web.reactive.function.client.WebClient
import reactor.core.publisher.Mono
import kotlin.test.assertEquals

// 예약 서버의 응답을 바꿔 가며, 대기열 등록을 받을지 확인한다
class OpenTimeCheckerTest {

    private var response: ClientResponse = ClientResponse.create(HttpStatus.SERVICE_UNAVAILABLE).build()
    private val checker = OpenTimeChecker(
        checkEnabled = true,
        reserveServerUrl = "http://reserve",
        webClientBuilder = WebClient.builder().exchangeFunction { Mono.just(response) }
    )

    @Test
    @DisplayName("오픈한 공연과 오픈 시각이 없는 공연만 등록 가능")
    fun `오픈 시각에 따른 등록`() = runBlocking {
        receive("""[
            {"performanceId": 1, "openAtMs": ${System.currentTimeMillis() - 1_000}},
            {"performanceId": 2, "openAtMs": null},
            {"performanceId": 3, "openAtMs": ${System.currentTimeMillis() + 60_000}}
        ]""")

        assertDoesNotThrow { checker.validateOpen("performance_1") }
        assertDoesNotThrow { checker.validateOpen("performance_2") }
        assertEquals(ErrorCode.RESERVATION_NOT_OPEN, rejectedCode("performance_3"))
        assertEquals(ErrorCode.NOT_EXIST_PERFORMANCE, rejectedCode("performance_4"))
    }

    @Test
    @DisplayName("공연 ID가 빠진 항목 - 0번 공연으로 등록하지 않고 나머지 공연만 등록 가능")
    fun `공연 ID가 없는 응답`() = runBlocking {
        receive("""[{"openAtMs": null}, {"performanceId": null, "openAtMs": null}, {"performanceId": 1, "openAtMs": null}]""")

        assertDoesNotThrow { checker.validateOpen("performance_1") }
        assertEquals(ErrorCode.NOT_EXIST_PERFORMANCE, rejectedCode("performance_0"))
        assertEquals(ErrorCode.NOT_EXIST_PERFORMANCE, rejectedCode("performance_null"))
    }

    @Test
    @DisplayName("예약 서버가 멈춤 - 마지막으로 받은 오픈 시각으로 계속 등록")
    fun `예약 서버 장애`() = runBlocking {
        receive("""[{"performanceId": 1, "openAtMs": null}]""")

        response = ClientResponse.create(HttpStatus.SERVICE_UNAVAILABLE).build()
        checker.refresh()

        assertDoesNotThrow { checker.validateOpen("performance_1") }
    }

    @Test
    @DisplayName("오픈 시각을 한 번도 받지 못함 - 오픈 여부를 알 수 없으므로 거절")
    fun `오픈 시각을 받기 전`() = runBlocking {
        checker.refresh()

        assertEquals(ErrorCode.RESERVE_SERVER_UNAVAILABLE, rejectedCode("performance_1"))
    }

    private suspend fun receive(body: String) {
        response = ClientResponse.create(HttpStatus.OK)
            .header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
            .body(body)
            .build()
        checker.refresh()
    }

    private fun rejectedCode(queueType: String): ErrorCode =
        assertThrows<ReserveException> { checker.validateOpen(queueType) }.errorCode
}
