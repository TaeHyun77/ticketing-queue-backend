package com.example.integrated

import com.example.integrated.queue.queue.QueueService
import com.example.integrated.queue.queue.dto.QueueChangePayload
import com.example.integrated.queue.sse.SseEventService
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import io.lettuce.core.RedisException
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.mockito.BDDMockito.given
import org.mockito.Mockito.mock
import org.springframework.data.redis.RedisSystemException
import reactor.test.StepVerifier
import java.time.Duration

class SseEventServiceTest {

    private val queueService = mock(QueueService::class.java)
    private val service = SseEventService(queueService, jacksonObjectMapper())

    private val userId = "user1"

    // 연결을 열어 두면 화면은 다시 연결하지 않아 복구된 뒤에도 순번을 받지 못한다
    @Test
    fun `Redis 장애 중에 연결하면 다시 연결할 시간만 알리고 연결을 닫는다`(): Unit = runBlocking {
        // failover 중 새 연결에서 실측한 예외
        given(queueService.getWaitQueueRank("redis_down", userId))
            .willThrow(RedisSystemException("Redis exception", RedisException("Currently not connected. Commands are rejected.")))

        StepVerifier.create(service.streamQueueEvents("redis_down", userId))
            .expectNextMatches { it.retry() == Duration.ofSeconds(3) && it.event() == null && it.data() == null }
            .expectComplete()
            .verify(Duration.ofSeconds(3))
    }

    @Test
    fun `일시 장애가 아닌 오류는 error 이벤트로 알리고 연결을 닫는다`(): Unit = runBlocking {
        given(queueService.getWaitQueueRank("broken", userId)).willThrow(IllegalStateException("버그"))

        StepVerifier.create(service.streamQueueEvents("broken", userId))
            .expectNextMatches { it.event() == "error" }
            .expectComplete()
            .verify(Duration.ofSeconds(3))
    }

    // 지난 알림을 다시 받으면 화면이 토큰을 요청했다가 거절당하고, 그 뒤 진짜 차례를 받지 못한다
    @Test
    fun `자리를 잃고 다시 등록한 사용자에게 지난 입장 알림을 보내지 않는다`(): Unit = runBlocking {
        val queueType = "registered_again"
        given(queueService.getWaitQueueRank(queueType, userId)).willReturn(3L)
        given(queueService.getAdmittedThrough(queueType)).willReturn(1L)
        SseEventService.emit(QueueChangePayload(queueType, "promote", setOf(userId), admittedThrough = 1))

        StepVerifier.create(service.streamQueueEvents(queueType, userId).map { it.event() })
            .expectNext("update")
            .then { SseEventService.emit(QueueChangePayload(queueType, "promote", setOf("other"), admittedThrough = 2)) }
            .expectNext("moved")
            .thenCancel()
            .verify(Duration.ofSeconds(3))
    }

    // 상태를 읽는 동안 승격되면 init은 대기 순번을 알리므로, 뒤이어 승격 알림이 와야 한다
    @Test
    fun `연결하는 동안 온 입장 알림은 놓치지 않는다`(): Unit = runBlocking {
        val queueType = "promoted_while_connecting"
        given(queueService.getWaitQueueRank(queueType, userId)).willAnswer {
            SseEventService.emit(QueueChangePayload(queueType, "promote", setOf(userId), admittedThrough = 1))
            1L
        }
        given(queueService.getAdmittedThrough(queueType)).willReturn(0L)

        StepVerifier.create(service.streamQueueEvents(queueType, userId).map { it.event() })
            .expectNext("update", "confirmed")
            .thenCancel()
            .verify(Duration.ofSeconds(3))
    }

    @Test
    fun `정상 연결은 승격과 취소 알림을 받는 동안 닫히지 않는다`(): Unit = runBlocking {
        val queueType = "healthy"
        given(queueService.getWaitQueueRank(queueType, userId)).willReturn(5L)
        given(queueService.getAdmittedThrough(queueType)).willReturn(10L)

        StepVerifier.create(service.streamQueueEvents(queueType, userId).map { it.event() })
            .expectNext("update")
            .then { SseEventService.emit(QueueChangePayload(queueType, "promote", setOf("other"), admittedThrough = 11)) }
            .expectNext("moved")
            .then { SseEventService.emit(QueueChangePayload(queueType, "cancel", setOf(userId))) }
            .expectNext("cancelled")
            .expectNoEvent(Duration.ofMillis(300))
            .thenCancel()
            .verify(Duration.ofSeconds(3))
    }
}
