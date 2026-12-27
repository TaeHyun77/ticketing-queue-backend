package com.example.integrated.queue.sse

import com.example.integrated.queue.queue.QueueService
import com.example.integrated.queue.queue.dto.QueueChangePayload
import com.example.integrated.queue.sse.event.CancelledSseEvent
import com.example.integrated.queue.sse.event.ConfirmSseEvent
import com.example.integrated.queue.sse.event.ErrorSseEvent
import com.example.integrated.queue.sse.event.MovedSseEvent
import com.example.integrated.queue.sse.event.UpdateSseEvent
import com.example.integrated.util.Loggable
import com.example.integrated.util.isRedisUnavailable
import com.fasterxml.jackson.databind.ObjectMapper
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.onStart
import kotlinx.coroutines.reactor.asFlux
import org.springframework.core.NestedExceptionUtils
import org.springframework.http.codec.ServerSentEvent
import org.springframework.stereotype.Service
import reactor.core.publisher.Flux
import reactor.core.publisher.Sinks
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap

@Service
class SseEventService(
    private val queueService: QueueService,
    private val objectMapper: ObjectMapper,
): Loggable {

    // queueType 별로 이벤트를 독립적으로 전달하기 위해 Flow를 분리
    companion object {
        const val EVENT_INIT = "init"
        const val EVENT_PROMOTE = "promote"
        const val EVENT_CANCEL = "cancel"
        const val EVENT_NONE = "none"

        private val RECONNECT_DELAY = Duration.ofSeconds(3)

        private val sinks = ConcurrentHashMap<String, MutableStateFlow<QueueChangePayload>>()

        fun getSink(queueType: String): MutableStateFlow<QueueChangePayload> {
            return sinks.computeIfAbsent(queueType) {
                MutableStateFlow(QueueChangePayload(queueType, EVENT_NONE, emptySet()))
            }
        }

        // 이 노드에 붙은 사용자별 SSE 연결의 취소 알림 통로 ("queueType:userId" → 연결별 sink, 같은 사용자의 여러 탭 대응)
        // 취소는 당사자에게만 의미가 있으므로 공유 StateFlow로 전원을 깨우지 않는다 — 2만 연결·초당 취소 20건에서
        // 취소 브로드캐스트의 코루틴 재개가 승격 팬아웃의 약 60배였다
        private val cancelSinks = ConcurrentHashMap<String, MutableSet<Sinks.Many<Unit>>>()

        // 승격 이벤트는 sink에 반영한다. 절대 커서(admittedThrough)가 단조 증가하므로 연속 promote는
        // 항상 서로 다른 값이 되어 conflation 억제가 발생하지 않고, 설령 유실돼도 최신 절대 커서로 순번이 복원된다.
        // 취소 이벤트는 해당 사용자의 연결이 이 노드에 있을 때만 그 연결에 전달한다 (다른 노드의 연결은 그 노드가 Pub/Sub로 받아 처리)
        fun emit(payload: QueueChangePayload) {
            if (payload.event == EVENT_CANCEL) {
                payload.ids.forEach { userId ->
                    cancelSinks["${payload.queueType}:$userId"]?.forEach { it.tryEmitNext(Unit) }
                }
                return
            }
            getSink(payload.queueType).value = payload
        }

        private fun registerCancelSink(key: String, sink: Sinks.Many<Unit>) {
            // compute 는 키 단위로 원자적이라, 마지막 연결 해제와 새 연결 등록이 겹쳐도 sink가 맵에서 빠지지 않는다
            cancelSinks.compute(key) { _, set -> (set ?: ConcurrentHashMap.newKeySet()).also { it.add(sink) } }
        }

        private fun unregisterCancelSink(key: String, sink: Sinks.Many<Unit>) {
            cancelSinks.computeIfPresent(key) { _, set -> set.remove(sink); if (set.isEmpty()) null else set }
        }
    }

    fun streamQueueEvents(
        queueType: String,
        userId: String
    ): Flux<ServerSentEvent<String>> {
        val initial = QueueChangePayload(queueType = queueType, event = EVENT_INIT, ids = emptySet())
        val sink = getSink(queueType)
        // StateFlow는 연결할 때 마지막 이벤트를 다시 전달한다. 자리를 회수당해 다시 등록한 사람이 지난 승격을
        // 자기 차례로 받지 않도록, 연결하기 전의 이벤트는 건너뛴다. 그때까지의 상태는 init이 알려 준다
        val lastEvent = sink.value
        val cancelSink = Sinks.many().unicast().onBackpressureBuffer<Unit>()

        // merge는 구독자마다 채널을 만들어 이벤트마다 채널 송수신·코루틴 재개 비용이 붙는다 (2만 연결 JFR에서 CPU의 약 20%).
        // StateFlow는 완료되지 않으므로 init을 앞에 붙이는 onStart로 충분하다 — init이 항상 첫 이벤트로 나간다
        val shared = sink
            .onStart { emit(initial) }
            .filter { it !== lastEvent && (it.event == EVENT_INIT || it.event == EVENT_PROMOTE) }
            .map { buildSseEvent(queueType, userId, it) }
            .catch { e -> emit(buildClosingEvent(e)) }
            .asFlux()
            // 오류로 끝나면 아래의 취소 알림도 끝내야 연결이 닫힌다
            .doOnComplete { cancelSink.tryEmitComplete() }

        // 취소 알림만 연결별 sink로 받아 합친다. Reactor merge는 한쪽만 방출할 때 큐 없이 바로 내려보내므로
        // 승격 이벤트 경로에 연결별 채널 비용이 다시 생기지 않는다
        val key = "$queueType:$userId"
        val cancelled = cancelSink.asFlux().map { sse("cancelled", CancelledSseEvent(userId)) }

        return Flux.merge(shared, cancelled)
            .doOnSubscribe { registerCancelSink(key, cancelSink) }
            .doFinally { unregisterCancelSink(key, cancelSink) }
    }

    private suspend fun buildSseEvent(
        queueType: String,
        userId: String,
        payload: QueueChangePayload,
    ): ServerSentEvent<String> {
        // 본인 승격 : ZRANK 없이 confirmed 즉시 송신
        if (payload.event == EVENT_PROMOTE && userId in payload.ids) {
            return sse("confirmed", ConfirmSseEvent(userId))
        }

        // promote 팬아웃(본인 미포함) : 구독자별 rank를 계산하지 않고 절대 커서만 전송
        if (payload.event == EVENT_PROMOTE) {
            return sse("moved", MovedSseEvent(payload.admittedThrough, payload.emitTs))
        }

        // init : 접속자 본인의 현재 rank 1회 조회 (연결당 1회, 팬아웃 아님)
        val rank = queueService.getWaitQueueRank(queueType, userId)

        if (rank > 0) {
            // 앵커용 절대 커서를 rank 다음에 읽습니다.
            val admittedThrough = queueService.getAdmittedThrough(queueType)
            return sse("update", UpdateSseEvent(rank, admittedThrough))
        }

        // 대기열에 없으면 참가열 확인 (Lua 원자성으로 둘 중 하나에 반드시 존재해야 정상)
        val isInAllowQueue = !queueService.isAllowTokenExpired(queueType, userId)

        return if (isInAllowQueue) {
            sse("confirmed", ConfirmSseEvent(userId))
        } else {
            // 대기열/참가열 모두 없음 → 취소 또는 토큰 만료
            sse("cancelled", CancelledSseEvent(userId))
        }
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
