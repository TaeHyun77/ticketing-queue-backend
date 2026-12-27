package com.example.integrated

import com.example.integrated.queue.queue.scheduler.QueueScheduler
import com.example.integrated.queue.queue.scheduler.QueueSchedulerService
import com.example.integrated.redis.RedisLockUtil
import com.example.integrated.redis.pubsub.RedisPublisher
import com.example.integrated.util.ALLOW_QUEUE
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.springframework.data.domain.Range
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory
import org.springframework.data.redis.core.ReactiveStringRedisTemplate
import org.testcontainers.containers.GenericContainer
import org.testcontainers.utility.DockerImageName
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * 입장 인원 제한 검증 ( 전체 정원, 주기당 상한, 공연 간 배분, 나타나지 않은 사람의 자리 회수 )
 * 여러 Lua 스크립트가 남은 인원 하나를 함께 차감해 지키는 규칙이므로 실제 Redis로 확인
 */
class AdmissionLimitTest {

    companion object {
        private const val WAITING = 0L
        private const val ENTERED = 1L
        private const val ALREADY_ENTERED = -2L
        private const val INTERVAL_MS = 50L

        private val redis = GenericContainer(DockerImageName.parse("redis:7.2")).withExposedPorts(6379).apply { start() }
        private val redisTemplate = ReactiveStringRedisTemplate(
            LettuceConnectionFactory(redis.host, redis.firstMappedPort).apply { afterPropertiesSet() }
        )
    }

    private lateinit var meterRegistry: MeterRegistry
    private lateinit var service: QueueSchedulerService
    private lateinit var scheduler: QueueScheduler

    @BeforeEach
    fun setUp() {
        redis.execInContainer("redis-cli", "FLUSHALL")
    }

    @Test
    @DisplayName("전체 정원 - 여러 공연에 입장한 인원의 합계가 정원을 넘지 않음")
    fun `전체 정원`() = runBlocking {
        limit(capacity = 5, perInterval = 100)

        repeat(4) { register("performance_1", "a$it") }
        repeat(4) { register("performance_2", "b$it") }
        assertEquals(5, admittedCount("performance_1", "performance_2"))

        nextInterval()
        assertEquals(5, admittedCount("performance_1", "performance_2"))
    }

    @Test
    @DisplayName("주기당 상한 - 바로 입장과 승격을 합쳐 상한까지만, 온 순서대로 입장")
    fun `주기당 상한`() = runBlocking {
        limit(capacity = 100, perInterval = 3)

        val results = (1..8).map { register("performance_1", "user$it") }
        assertEquals(List(3) { ENTERED } + List(5) { WAITING }, results)

        // 방금 바로 입장한 3명이 상한을 채웠으므로, 주기가 곧바로 시작되면 아무도 들어가지 않는다
        assertEquals(0, service.refillQuota(INTERVAL_MS))

        nextInterval()
        assertEquals((1..6).map { "user$it" }.toSet(), admittedUsers("performance_1"))

        nextInterval()
        assertEquals((1..8).map { "user$it" }.toSet(), admittedUsers("performance_1"))

        // 대기자 2명이 쓰고 남은 1명은 다음 주기를 기다리지 않고 바로 입장한다
        assertEquals(ENTERED, register("performance_1", "user9"))
        assertEquals(WAITING, register("performance_1", "user10"))
    }

    @Test
    @DisplayName("늦어진 승격 - 서버가 밀려 앞 주기의 승격이 다음 주기와 붙어도 합쳐서 상한까지만 입장")
    fun `늦어진 승격`() = runBlocking {
        limit(capacity = 100, perInterval = 3)
        repeat(9) { register("performance_1", "user$it") }
        delay(INTERVAL_MS)

        val quota = service.refillQuota(INTERVAL_MS)
        delay(INTERVAL_MS)
        assertEquals(3, service.promoteUsers("performance_1", quota))

        assertEquals(0, service.refillQuota(INTERVAL_MS))
        nextInterval()
        assertEquals(9, admittedCount("performance_1"))
    }

    @Test
    @DisplayName("공연 간 배분 - 똑같이 나누고, 대기자가 적은 공연이 남긴 몫은 많은 공연이 사용")
    fun `공연 간 배분`() = runBlocking {
        limit(capacity = 1, perInterval = 100)
        register("performance_0", "first")
        repeat(20) { register("performance_1", "a$it") }
        repeat(2) { register("performance_2", "b$it") }
        repeat(20) { register("performance_3", "c$it") }
        nextInterval()

        limit(capacity = 100, perInterval = 12)

        // 대기자가 없는 공연과 2명뿐인 공연이 남긴 몫을 나머지 두 공연이 5명씩 나눠 갖는다
        assertEquals(2, admittedCount("performance_2"))
        assertEquals(5, admittedCount("performance_1"))
        assertEquals(5, admittedCount("performance_3"))
    }

    @Test
    @DisplayName("빈자리 - 취소하거나 입장 시간이 끝난 만큼 다음 주기에 입장")
    fun `빈자리`() = runBlocking {
        limit(capacity = 2, perInterval = 100, ttlMs = 400)
        repeat(5) { register("performance_1", "user$it") }

        service.cancelUser("performance_1", "user0")
        nextInterval()
        assertEquals(setOf("user1", "user2"), admittedUsers("performance_1"))

        delay(500)
        nextInterval()
        assertEquals(setOf("user3", "user4"), admittedUsers("performance_1"))
    }

    @Test
    @DisplayName("입장 시간이 끝난 사용자의 재등록 - 정리되기 전이라도 중복으로 거절하지 않음")
    fun `만료 후 재등록`() = runBlocking {
        limit(capacity = 10, perInterval = 10, ttlMs = 100)
        register("performance_1", "user1")

        delay(150)
        assertEquals(ENTERED, register("performance_1", "user1"))
    }

    @Test
    @DisplayName("자리 회수 - 확인 시간 안에 토큰을 받지 않은 사용자의 자리만 다음 대기자에게 넘어감")
    fun `자리 회수`() = runBlocking {
        limit(capacity = 2, perInterval = 100, confirmTtlMs = 500)
        register("performance_1", "arrived")
        register("performance_1", "missing")
        repeat(3) { register("performance_1", "waiting$it") }
        service.confirmAdmission("performance_1", "arrived")

        nextInterval()
        assertEquals(setOf("arrived", "missing"), admittedUsers("performance_1"))

        delay(500)
        nextInterval()
        assertEquals(setOf("arrived", "waiting0"), admittedUsers("performance_1"))

        // 대기열에서 승격된 사용자의 자리도 똑같이 회수하고, 회수한 뒤에는 토큰을 발급하지 않는다
        delay(500)
        nextInterval()
        assertEquals(setOf("arrived", "waiting1"), admittedUsers("performance_1"))
        assertNull(service.confirmAdmission("performance_1", "waiting0"))
    }

    @Test
    @DisplayName("자리를 놓친 사용자의 재등록 - 회수되기 전이라도 중복으로 거절하지 않음")
    fun `놓친 뒤 재등록`() = runBlocking {
        limit(capacity = 10, perInterval = 10, confirmTtlMs = 200)
        register("performance_1", "user1")
        assertEquals(ALREADY_ENTERED, register("performance_1", "user1"))

        delay(250)
        assertEquals(ENTERED, register("performance_1", "user1"))
    }

    @Test
    @DisplayName("입장 지표 - 바로 입장과 승격을 모두 세고, 토큰을 다시 받아도 한 번만 셈")
    fun `입장 지표`() = runBlocking {
        limit(capacity = 3, perInterval = 100)
        repeat(4) { register("performance_1", "user$it") }

        val firstExpireAt = service.confirmAdmission("performance_1", "user0")
        assertEquals(firstExpireAt, service.confirmAdmission("performance_1", "user0"))

        service.cancelUser("performance_1", "user1")
        nextInterval()

        assertEquals(4.0, meterRegistry.counter("queue.admission.admitted").count())
        assertEquals(1.0, meterRegistry.counter("queue.admission.confirmed").count())
    }

    @Test
    @DisplayName("동시 등록과 승격 - 정원과 주기당 상한을 넘지 않고 모두 한 번씩만 입장")
    fun `동시 등록`() = runBlocking {
        val perInterval = 20
        limit(capacity = 100, perInterval = perInterval.toLong())
        val queues = listOf("performance_1", "performance_2", "performance_3")

        (1..8).forEach { interval ->
            val registrations = (1..60).map {
                launch(Dispatchers.IO) { register(queues[it % 3], "user-$interval-$it") }
            }
            nextInterval()
            registrations.forEach { it.join() }

            val admitted = admittedCount(*queues.toTypedArray())
            assertTrue(admitted <= 100, "정원 초과 ${admitted}명")
        }
        assertEquals(100, admittedCount(*queues.toTypedArray()))

        // 등록이 주기의 앞뒤에 걸쳐도, 한 주기 길이의 어떤 구간에도 상한보다 많이 들어가지 않는다
        val times = queues.flatMap { admittedTimes(it) }.sorted()
        val largest = times.indices.maxOf { start -> times.drop(start).count { it - times[start] < INTERVAL_MS } }
        assertTrue(largest <= perInterval, "한 주기 안에 ${largest}명 입장")
    }

    // 정원과 상한을 정하고 첫 주기를 시작한다
    private suspend fun limit(capacity: Long, perInterval: Long, ttlMs: Long = 60_000, confirmTtlMs: Long = 60_000) {
        meterRegistry = SimpleMeterRegistry()
        service = QueueSchedulerService(
            capacity, perInterval, ttlMs, confirmTtlMs, redisTemplate, RedisPublisher(redisTemplate), jacksonObjectMapper(), meterRegistry
        )
        scheduler = QueueScheduler(INTERVAL_MS, service, RedisLockUtil(redisTemplate), redisTemplate)
        nextInterval()
    }

    // 스케줄링 락은 lease가 지나야 풀리므로 한 주기를 기다린 뒤 실행한다
    private suspend fun nextInterval() {
        delay(INTERVAL_MS + 5)
        scheduler.scheduling()
    }

    private suspend fun register(queueType: String, userId: String): Long = service.enqueueOrAllow(queueType, userId)

    private suspend fun admittedUsers(queueType: String): Set<String> =
        redisTemplate.opsForZSet().range("$queueType$ALLOW_QUEUE", Range.unbounded()).collectList().awaitSingle().toSet()

    // 점수는 만료 시각이므로 모두 같은 시간만큼 뒤로 밀린 입장 시각과 같다
    private suspend fun admittedTimes(queueType: String): List<Long> =
        redisTemplate.opsForZSet().rangeWithScores("$queueType$ALLOW_QUEUE", Range.unbounded())
            .map { it.score!!.toLong() }.collectList().awaitSingle()

    private suspend fun admittedCount(vararg queueTypes: String): Int = queueTypes.sumOf { admittedUsers(it).size }
}
