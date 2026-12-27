package com.example.integrated

import com.example.integrated.queue.queue.QueueService
import com.example.integrated.queue.queue.dto.AdmissionProgress
import com.example.integrated.queue.queue.dto.WaitPosition
import com.example.integrated.queue.sse.SseEventService
import com.fasterxml.jackson.core.JsonParseException
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import io.lettuce.core.RedisException
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.mockito.BDDMockito.given
import org.mockito.Mockito.mock
import org.mockito.Mockito.times
import org.mockito.Mockito.verify
import org.springframework.data.redis.RedisSystemException
import reactor.core.publisher.Flux
import reactor.test.StepVerifier
import java.net.SocketException
import java.time.Duration
import java.util.concurrent.atomic.AtomicReference

class SseEventServiceTest {

    private val queueService = mock(QueueService::class.java)
    private val service = SseEventService(queueService, jacksonObjectMapper(), pollMs = 10)

    private val userId = "user1"

    // failover 중 새 연결에서 실측한 예외
    private val redisDown = RedisSystemException("Redis exception", RedisException("Currently not connected. Commands are rejected."))

    // 서버가 Redis에서 읽을 번호. 테스트가 도는 중에 바꿔 입장을 흉내 낸다
    private val progress = AtomicReference(AdmissionProgress(lastSeq = 0, admittedThrough = 0))

    @AfterEach
    fun tearDown() = service.stopPolling()

    // 연결을 열어 두면 화면은 다시 연결하지 않아 복구된 뒤에도 순번을 받지 못한다
    @Test
    fun `Redis 장애 중에 연결하면 다시 연결할 시간만 알리고 연결을 닫는다`(): Unit = runBlocking {
        given(queueService.findWaitPosition("redis_down", userId)).willThrow(redisDown)

        StepVerifier.create(service.streamQueueEvents("redis_down", userId))
            .expectNextMatches { it.retry() == Duration.ofSeconds(3) && it.event() == null && it.data() == null }
            .expectComplete()
            .verify(Duration.ofSeconds(3))
    }

    // 마스터를 종료한 시험에서 실측한 예외. error 이벤트를 받은 화면은 다시 연결하지 않아 차례를 잃는다
    @Test
    fun `명령을 처리하는 중에 연결이 끊겨도 다시 연결할 시간을 알린다`(): Unit = runBlocking {
        given(queueService.findWaitPosition("connection_reset", userId)).willAnswer { throw SocketException("Connection reset") }

        StepVerifier.create(service.streamQueueEvents("connection_reset", userId))
            .expectNextMatches { it.retry() == Duration.ofSeconds(3) && it.event() == null }
            .expectComplete()
            .verify(Duration.ofSeconds(3))
    }

    @Test
    fun `일시 장애가 아닌 오류는 error 이벤트로 알리고 연결을 닫는다`(): Unit = runBlocking {
        for (bug in listOf(IllegalStateException("버그"), JsonParseException(null, "버그"))) {
            val queueType = bug.javaClass.simpleName
            given(queueService.findWaitPosition(queueType, userId)).willAnswer { throw bug }

            StepVerifier.create(service.streamQueueEvents(queueType, userId))
                .expectNextMatches { it.event() == "error" }
                .expectComplete()
                .verify(Duration.ofSeconds(3))
        }
    }

    // 지난 알림을 다시 받으면 화면이 토큰을 요청했다가 거절당하고, 그 뒤 진짜 차례를 받지 못한다
    @Test
    fun `자리를 잃고 다시 등록한 사용자에게 지난 입장 알림을 보내지 않는다`(): Unit = runBlocking {
        val queueType = "registered_again"
        given(queueService.findWaitPosition(queueType, userId)).willReturn(WaitPosition(rank = 3, seq = 8, admittedThrough = 5))
        progress.set(AdmissionProgress(lastSeq = 5, admittedThrough = 5))

        StepVerifier.create(events(queueType))
            .expectNext("update")
            .then { progress.set(AdmissionProgress(lastSeq = 6, admittedThrough = 6)) }
            .expectNext("moved")
            .expectNoEvent(Duration.ofMillis(200))
            .thenCancel()
            .verify(Duration.ofSeconds(3))
    }

    @Test
    fun `순번을 읽은 직후에 입장해도 알림을 놓치지 않는다`(): Unit = runBlocking {
        val queueType = "promoted_while_connecting"
        given(queueService.findWaitPosition(queueType, userId)).willReturn(WaitPosition(rank = 1, seq = 1, admittedThrough = 0), null)
        given(queueService.isAllowTokenExpired(queueType, userId)).willReturn(false)
        progress.set(AdmissionProgress(lastSeq = 1, admittedThrough = 1))

        StepVerifier.create(events(queueType))
            .expectNext("update", "confirmed")
            .thenCancel()
            .verify(Duration.ofSeconds(3))
    }

    @Test
    fun `번호를 여러 번 읽지 못해도 다시 읽은 번호 하나로 입장을 알린다`(): Unit = runBlocking {
        val queueType = "missed_numbers"
        given(queueService.findWaitPosition(queueType, userId)).willReturn(WaitPosition(rank = 40, seq = 40, admittedThrough = 0), null)
        given(queueService.isAllowTokenExpired(queueType, userId)).willReturn(false)
        given(queueService.getAdmissionProgress(queueType))
            .willThrow(redisDown, redisDown, redisDown)
            .willReturn(AdmissionProgress(lastSeq = 50, admittedThrough = 50))
        service.startPolling()

        StepVerifier.create(service.streamQueueEvents(queueType, userId).map { it.event() })
            .expectNext("update", "confirmed")
            .thenCancel()
            .verify(Duration.ofSeconds(3))
    }

    // 장애 전환으로 옛 상태가 돌아온 경우. 기다리는 사람마다 쉬지 않고 조회하면 복구 중인 Redis에 부하가 몰린다
    @Test
    fun `번호가 지났는데 대기열에 남아 있으면 순번을 다시 알리고 되풀이해 조회하지 않는다`(): Unit = runBlocking {
        val queueType = "rolled_back"
        given(queueService.findWaitPosition(queueType, userId)).willReturn(WaitPosition(rank = 2, seq = 3, admittedThrough = 3))
        progress.set(AdmissionProgress(lastSeq = 3, admittedThrough = 3))

        StepVerifier.create(events(queueType))
            .expectNext("update", "update")
            .expectNoEvent(Duration.ofMillis(200))
            .thenCancel()
            .verify(Duration.ofSeconds(3))
        verify(queueService, times(2)).findWaitPosition(queueType, userId)
    }

    @Test
    fun `취소한 사용자의 연결은 차례가 됐을 때 취소를 알리고 닫히지 않는다`(): Unit = runBlocking {
        val queueType = "cancelled"
        given(queueService.findWaitPosition(queueType, userId)).willReturn(WaitPosition(rank = 5, seq = 15, admittedThrough = 10), null)
        given(queueService.isAllowTokenExpired(queueType, userId)).willReturn(true)
        progress.set(AdmissionProgress(lastSeq = 11, admittedThrough = 11))

        StepVerifier.create(events(queueType))
            .expectNext("update", "moved")
            .then { progress.set(AdmissionProgress(lastSeq = 15, admittedThrough = 15)) }
            .expectNext("cancelled")
            .expectNoEvent(Duration.ofMillis(300))
            .thenCancel()
            .verify(Duration.ofSeconds(3))
    }

    private suspend fun events(queueType: String): Flux<String> {
        given(queueService.getAdmissionProgress(queueType)).willAnswer { progress.get() }
        service.startPolling()
        return service.streamQueueEvents(queueType, userId).map { it.event() }
    }
}
