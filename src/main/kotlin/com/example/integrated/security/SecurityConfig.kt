package com.example.integrated.security

import com.example.integrated.reserveException.ErrorCode
import com.example.integrated.reserveException.ErrorCodeDto
import com.fasterxml.jackson.databind.ObjectMapper
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.security.authentication.ReactiveAuthenticationManager
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity
import org.springframework.security.config.web.server.SecurityWebFiltersOrder
import org.springframework.security.config.web.server.ServerHttpSecurity
import org.springframework.security.web.server.SecurityWebFilterChain
import org.springframework.security.web.server.authentication.AuthenticationWebFilter
import org.springframework.web.cors.CorsConfiguration
import org.springframework.web.cors.reactive.CorsConfigurationSource
import org.springframework.web.cors.reactive.UrlBasedCorsConfigurationSource
import org.springframework.web.server.ServerWebExchange
import reactor.core.publisher.Mono

@Configuration
@EnableWebFluxSecurity
class SecurityConfig(
    private val loginTokenConverter: LoginTokenConverter,
    private val objectMapper: ObjectMapper
) {

    @Bean
    fun securityWebFilterChain(http: ServerHttpSecurity): SecurityWebFilterChain {
        return http
            .cors { it.configurationSource(corsConfigurationSource()) }
            .csrf { it.disable() }
            .addFilterAt(loginTokenFilter(), SecurityWebFiltersOrder.AUTHENTICATION)
            .exceptionHandling { it.authenticationEntryPoint { exchange, _ -> respondLoginRequired(exchange) } }
            .authorizeExchange { exchanges ->
                exchanges
                    .pathMatchers("/actuator/**").permitAll()
                    .anyExchange().authenticated()
            }
            .build()
    }

    // 토큰은 converter가 이미 검증했으므로 그대로 통과시킨다
    private fun loginTokenFilter(): AuthenticationWebFilter =
        AuthenticationWebFilter(ReactiveAuthenticationManager { Mono.just(it) })
            .apply { setServerAuthenticationConverter(loginTokenConverter) }

    // 보안 필터에서 거절한 요청은 CustomExceptionHandler를 거치지 않으므로 같은 형식의 응답을 직접 쓴다
    private fun respondLoginRequired(exchange: ServerWebExchange): Mono<Void> {
        val errorCode = ErrorCode.LOGIN_REQUIRED
        val body = objectMapper.writeValueAsBytes(
            ErrorCodeDto(code = errorCode.errorCode, message = errorCode.message, detail = null)
        )

        val response = exchange.response
        response.statusCode = HttpStatus.UNAUTHORIZED
        response.headers.contentType = MediaType.APPLICATION_JSON
        return response.writeWith(Mono.just(response.bufferFactory().wrap(body)))
    }

    @Bean
    fun corsConfigurationSource(): CorsConfigurationSource {
        val configuration = CorsConfiguration()
        configuration.allowedOrigins = listOf("http://localhost:3000") // 프론트 주소
        configuration.allowedMethods = listOf("GET", "POST", "PUT", "DELETE", "OPTIONS")
        configuration.allowCredentials = true
        configuration.allowedHeaders = listOf("*")
        configuration.exposedHeaders = listOf("Authorization")
        configuration.maxAge = 3600L

        val source = UrlBasedCorsConfigurationSource()
        source.registerCorsConfiguration("/**", configuration)
        return source
    }
}