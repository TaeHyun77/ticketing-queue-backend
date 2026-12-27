package com.example.integrated.queue.queue

import com.example.integrated.queue.queue.dto.PerformanceOpenTimeResDto
import com.example.integrated.reserveException.ErrorCode
import com.example.integrated.reserveException.ReserveException
import com.example.integrated.util.Loggable
import kotlinx.coroutines.reactor.awaitSingle
import org.springframework.beans.factory.annotation.Value
import org.springframework.http.HttpStatus
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import org.springframework.web.reactive.function.client.WebClient
import org.springframework.web.reactive.function.client.WebClientException
import org.springframework.web.reactive.function.client.bodyToFlux
import java.time.Duration
import java.util.concurrent.TimeoutException

// 예매 오픈 전이거나 없는 공연의 대기열 등록을 막는다.
// 등록할 때마다 예약 서버에 물으면 오픈 순간의 요청이 그대로 예약 서버로 넘어가므로, 오픈 시각을 주기적으로 모두 받아 둔다.
@Component
class OpenTimeChecker(
    @Value("\${queue.open-time.check-enabled}")
    private val checkEnabled: Boolean,

    @Value("\${reserve.server.url}")
    reserveServerUrl: String,

    webClientBuilder: WebClient.Builder
) : Loggable {

    companion object {
        private val REQUEST_TIMEOUT: Duration = Duration.ofSeconds(3)
        private const val NO_LIMIT = 0L
    }

    private val webClient: WebClient = webClientBuilder.baseUrl(reserveServerUrl).build()

    // 대기열 이름별 오픈 시각(epoch 밀리초). 한 번도 받지 못했으면 null
    @Volatile
    private var openTimes: Map<String, Long>? = null

    @Scheduled(fixedDelayString = "\${queue.open-time.refresh-ms}")
    suspend fun refresh() {
        if (!checkEnabled) return

        try {
            val received = webClient.get()
                .uri("/reserve/performance/get/open-times")
                .retrieve()
                .bodyToFlux<PerformanceOpenTimeResDto>()
                .collectList()
                .timeout(REQUEST_TIMEOUT)
                .awaitSingle()
            openTimes = toOpenTimes(received)
        } catch (e: WebClientException) {
            logRefreshFailure(e)
        } catch (e: TimeoutException) {
            logRefreshFailure(e)
        }
    }

    fun validateOpen(queueType: String) {
        if (!checkEnabled) return

        val openTimes = openTimes
            ?: throw ReserveException(HttpStatus.SERVICE_UNAVAILABLE, ErrorCode.RESERVE_SERVER_UNAVAILABLE)
        val openAtMs = openTimes[queueType]
            ?: throw ReserveException(HttpStatus.NOT_FOUND, ErrorCode.NOT_EXIST_PERFORMANCE)

        if (System.currentTimeMillis() < openAtMs) {
            throw ReserveException(HttpStatus.CONFLICT, ErrorCode.RESERVATION_NOT_OPEN)
        }
    }

    // 공연 ID가 빠진 항목은 어느 공연인지 알 수 없어 제외한다. 그 공연은 등록이 거절되므로 원인을 찾을 수 있게 로그를 남긴다
    private fun toOpenTimes(received: List<PerformanceOpenTimeResDto>): Map<String, Long> {
        val (identified, unidentified) = received.partition { it.performanceId != null }
        if (unidentified.isNotEmpty()) {
            log.warn { "공연 ID가 없는 오픈 시각 ${unidentified.size}건 제외" }
        }
        return identified.associate { "performance_${it.performanceId}" to (it.openAtMs ?: NO_LIMIT) }
    }

    // 예약 서버가 잠시 멈춰도 마지막으로 받은 오픈 시각으로 등록을 계속 받는다
    private fun logRefreshFailure(e: Exception) {
        log.warn { "예매 오픈 시각 조회 실패, 마지막으로 받은 값 사용 : ${e.message}" }
    }
}
