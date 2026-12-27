package com.example.integrated

import com.example.integrated.queue.queue.OpenTimeChecker
import com.example.integrated.queue.queue.QueueService
import com.example.integrated.queue.queue.QueueTokenProvider
import com.example.integrated.queue.queue.scheduler.QueueSchedulerService
import com.example.integrated.queue.sse.SseEventService
import com.example.integrated.util.ADMISSION_QUOTA_KEY
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory
import org.springframework.data.redis.core.ReactiveStringRedisTemplate
import org.testcontainers.containers.GenericContainer
import org.testcontainers.utility.DockerImageName
import reactor.core.publisher.Flux
import reactor.test.StepVerifier
import java.time.Duration

/**
 * 입장 알림 검증 ( 승격할 때 남긴 번호로 기다리던 연결에 순번과 입장을 알림 )
 * 번호를 쓰는 스크립트와 읽는 스크립트가 서로 맞아야 하므로 실제 Redis로 확인
 */
class AdmissionNotificationTest {

    companion object {
        private const val QUEUE = "performance_1"

        private val redis = GenericContainer(DockerImageName.parse("redis:7.2")).withExposedPorts(6379).apply { start() }
        private val redisTemplate = ReactiveStringRedisTemplate(
            LettuceConnectionFactory(redis.host, redis.firstMappedPort).apply { afterPropertiesSet() }
        )
    }

    private val schedulerService = QueueSchedulerService(100, 100, 60_000, 60_000, redisTemplate, SimpleMeterRegistry())
    private val queueService = QueueService(
        mock(OpenTimeChecker::class.java), mock(QueueTokenProvider::class.java), schedulerService, redisTemplate
    )
    private val sseEventService = SseEventService(queueService, jacksonObjectMapper(), pollMs = 10)

    @BeforeEach
    fun setUp() {
        redis.execInContainer("redis-cli", "FLUSHALL")
        sseEventService.startPolling()
    }

    @AfterEach
    fun tearDown() = sseEventService.stopPolling()

    @Test
    @DisplayName("입장 알림 - 내 번호가 지나기 전에는 순번만, 지나면 입장을 알림")
    fun `입장 알림`(): Unit = runBlocking {
        register(4)

        StepVerifier.create(events("user4"))
            .expectNext("""update {"rank":4,"admittedThrough":0}""")
            .then { promote(2) }
            .expectNextMatches { it.startsWith("""moved {"admittedThrough":2,""") }
            .then { promote(2) }
            .expectNext("""confirmed {"userId":"user4"}""")
            .thenCancel()
            .verify(Duration.ofSeconds(3))
    }

    @Test
    @DisplayName("맨 뒤로 이동 - 다른 탭에서 새로고침해 밀려나도 새 순번을 받고, 바뀐 차례에 입장")
    fun `맨 뒤로 이동`(): Unit = runBlocking {
        register(4)

        StepVerifier.create(events("user1"))
            .expectNext("""update {"rank":1,"admittedThrough":0}""")
            .then {
                runBlocking { queueService.moveToWaitQueueTail(QUEUE, "user1") }
                promote(2)
            }
            .expectNext("""update {"rank":2,"admittedThrough":2}""")
            .then { promote(2) }
            .expectNext("""confirmed {"userId":"user1"}""")
            .thenCancel()
            .verify(Duration.ofSeconds(3))
    }

    // 남은 입장 인원이 없으므로 모두 대기열에 들어간다
    private suspend fun register(count: Int) = (1..count).forEach { schedulerService.enqueueOrAllow(QUEUE, "user$it") }

    private fun promote(count: Long) = runBlocking {
        redisTemplate.opsForValue().set(ADMISSION_QUOTA_KEY, count.toString()).awaitSingle()
        schedulerService.promoteUsers(QUEUE, count)
    }

    private fun events(userId: String): Flux<String> =
        sseEventService.streamQueueEvents(QUEUE, userId).map { "${it.event()} ${it.data()}" }
}
