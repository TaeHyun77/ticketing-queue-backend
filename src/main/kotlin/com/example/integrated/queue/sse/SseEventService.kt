package com.example.integrated.queue.sse

import com.example.integrated.queue.queue.QueueService
import com.example.integrated.queue.queue.dto.AdmissionProgress
import com.example.integrated.queue.sse.event.CancelledSseEvent
import com.example.integrated.queue.sse.event.ConfirmSseEvent
import com.example.integrated.queue.sse.event.ErrorSseEvent
import com.example.integrated.queue.sse.event.MovedSseEvent
import com.example.integrated.queue.sse.event.UpdateSseEvent
import com.example.integrated.util.Loggable
import com.example.integrated.util.isRedisUnavailable
import com.fasterxml.jackson.databind.ObjectMapper
import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.launch
import kotlinx.coroutines.reactor.asFlux
import org.springframework.beans.factory.annotation.Value
import org.springframework.core.NestedExceptionUtils
import org.springframework.http.codec.ServerSentEvent
import org.springframework.stereotype.Service
import reactor.core.publisher.Flux
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap

@Service
class SseEventService(
    private val queueService: QueueService,
    private val objectMapper: ObjectMapper,

    @Value("\${queue.notify.poll-ms}")
    private val pollMs: Long
): Loggable {

    companion object {
        private val RECONNECT_DELAY = Duration.ofSeconds(3)
    }

    private val progresses = ConcurrentHashMap<String, MutableStateFlow<AdmissionProgress>>()
    private val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())

    // 누가 입장했는지 서버끼리 알리지 않고, 서버마다 몇 번까지 입장했는지 읽는다.
    // 장애로 몇 번 읽지 못해도 다음에 읽은 번호에 그동안의 입장이 모두 들어 있어 놓치는 사람이 없다
    @PostConstruct
    fun startPolling() {
        scope.launch {
            var failing = false

            while (true) {
                try {
                    refreshProgresses()
                    failing = false
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    // 읽는 간격이 짧아, 장애가 이어지는 동안에는 처음 한 번만 남긴다
                    if (!failing) logPollingFailure(e)
                    failing = true
                }
                delay(pollMs)
            }
        }
    }

    @PreDestroy
    fun stopPolling() = scope.cancel()

    private suspend fun refreshProgresses() {
        for ((queueType, progress) in progresses) {
            // 기다리는 사람이 없는 공연은 읽지 않는다
            if (progress.subscriptionCount.value > 0) {
                progress.value = queueService.getAdmissionProgress(queueType)
            }
        }
    }

    private fun logPollingFailure(e: Exception) {
        if (isRedisUnavailable(e)) {
            log.warn { "입장 번호 조회 실패, 복구될 때까지 다시 시도 : ${NestedExceptionUtils.getMostSpecificCause(e).message}" }
        } else {
            log.error(e) { "입장 번호 조회 중 에러" }
        }
    }

    fun streamQueueEvents(
        queueType: String,
        userId: String
    ): Flux<ServerSentEvent<String>> {
        val progress = progresses.computeIfAbsent(queueType) { MutableStateFlow(AdmissionProgress(0, 0)) }

        return flow {
            var lastChecked: AdmissionProgress? = null

            while (true) {
                val position = queueService.findWaitPosition(queueType, userId) ?: break
                emit(sse("update", UpdateSseEvent(position.rank, position.admittedThrough)))

                // 내 번호가 지날 때까지 순번만 알리고, 지나면 실제 상태를 다시 확인한다.
                // 장애 전환으로 옛 상태가 돌아오면 번호가 지났어도 대기열에 남아 있을 수 있다.
                // 이때 쉬지 않고 조회하지 않도록 이미 확인한 값은 건너뛴다
                lastChecked = progress
                    .filter { it != lastChecked }
                    .onEach {
                        if (it.lastSeq < position.seq && it.admittedThrough > position.admittedThrough) {
                            emit(sse("moved", MovedSseEvent(it.admittedThrough, System.currentTimeMillis())))
                        }
                    }
                    .first { it.lastSeq >= position.seq }
            }

            // 대기열과 참가열은 스크립트가 한 번에 옮기므로, 둘 다 없으면 취소했거나 자리를 잃은 것이다
            val entered = !queueService.isAllowTokenExpired(queueType, userId)
            emit(if (entered) sse("confirmed", ConfirmSseEvent(userId)) else sse("cancelled", CancelledSseEvent(userId)))

            // 연결은 화면이 닫는다. 서버가 먼저 닫으면 EventSource가 다시 연결한다
            awaitCancellation()
        }
            .catch { e -> emit(buildClosingEvent(e)) }
            .asFlux()
    }

    // 오류가 났을 때 마지막으로 보내고 연결을 닫는 이벤트
    private fun buildClosingEvent(e: Throwable): ServerSentEvent<String> {
        if (isRedisUnavailable(e)) {
            log.warn { "Redis 연결 실패로 SSE 종료 : ${NestedExceptionUtils.getMostSpecificCause(e).message}" }

            // 열린 연결이 끝나면 EventSource가 스스로 다시 연결해, Redis가 복구된 뒤 순번을 다시 받는다.
            // 처음부터 503으로 거절하면 다시 연결하지 않으므로 200으로 열고 닫는다
            return ServerSentEvent.builder<String>()
                .retry(RECONNECT_DELAY)
                .comment("redis-unavailable")
                .build()
        }

        log.error(e) { "SSE 처리 중 에러" }
        return sse("error", ErrorSseEvent("SSE 이벤트 생성 실패"))
    }

    private fun sse(name: String, payload: Any): ServerSentEvent<String> =
        ServerSentEvent.builder(objectMapper.writeValueAsString(payload))
            .event(name)
            .build()
}
