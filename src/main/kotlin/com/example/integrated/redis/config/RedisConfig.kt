package com.example.integrated.redis.config

import com.example.integrated.util.Loggable
import io.lettuce.core.ClientOptions
import io.lettuce.core.SocketOptions
import io.lettuce.core.TimeoutOptions
import io.lettuce.core.resource.ClientResources
import io.lettuce.core.resource.DefaultClientResources
import io.lettuce.core.resource.Delay
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory
import org.springframework.data.redis.connection.RedisSentinelConfiguration
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory
import org.springframework.data.redis.core.ReactiveRedisTemplate
import org.springframework.data.redis.listener.ReactiveRedisMessageListenerContainer
import org.springframework.data.redis.serializer.RedisSerializationContext
import org.springframework.data.redis.serializer.StringRedisSerializer
import java.time.Duration
import java.util.concurrent.TimeUnit

@Configuration
class RedisConfig(
    @Value("\${spring.redis.sentinel.master}") val master: String,
    @Value("\${spring.redis.sentinel.nodes}") val sentinelNodes: String,
    @Value("\${spring.redis.connect-timeout-ms}") val connectTimeoutMs: Long
): Loggable {

    companion object {
        private val MAX_RECONNECT_DELAY = Duration.ofSeconds(1)
    }

    // 재시도 간격은 기본값이면 30초까지 늘어나, Redis가 오래 죽었다 돌아오면 서버마다 다시 연결되는 시각이 벌어진다.
    // 먼저 연결된 서버가 보낸 입장 알림을 나머지 서버가 놓치지 않도록 상한을 짧게 둔다
    @Bean(destroyMethod = "shutdown")
    fun clientResources(): ClientResources =
        DefaultClientResources.builder()
            .reconnectDelay(Delay.exponential(Duration.ZERO, MAX_RECONNECT_DELAY, 2, TimeUnit.MILLISECONDS))
            .build()

    @Bean
    fun lettuceConnectionFactory(): LettuceConnectionFactory {
        val sentinelConfig = RedisSentinelConfiguration().master(master)

        sentinelNodes.split(",").forEach {
            val (host, port) = it.trim().split(":")
            sentinelConfig.sentinel(host, port.toInt())
        }

        val clientConfig = LettuceClientConfiguration.builder()
            .clientResources(clientResources())
            .clientOptions(
                ClientOptions.builder()
                    .autoReconnect(true)
                    .socketOptions(
                        SocketOptions.builder()
                            .connectTimeout(Duration.ofMillis(connectTimeoutMs))
                            .build()
                    )
                    .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
                    .timeoutOptions(
                        TimeoutOptions.builder()
                            .fixedTimeout(Duration.ofSeconds(5))
                            .build()
                    )
                    .build()
            )
            .build()

        return LettuceConnectionFactory(sentinelConfig, clientConfig)
    }

    @Bean
    fun reactiveRedisTemplate(): ReactiveRedisTemplate<String, String> {
        val context = RedisSerializationContext
            .newSerializationContext<String, String>(StringRedisSerializer())
            .value(StringRedisSerializer())
            .build()

        return ReactiveRedisTemplate(lettuceConnectionFactory(), context)
    }

    @Bean
    fun listenerContainer(
        lettuceConnectionFactory: ReactiveRedisConnectionFactory
    ): ReactiveRedisMessageListenerContainer {
        return ReactiveRedisMessageListenerContainer(lettuceConnectionFactory)
    }
}
