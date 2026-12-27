package com.example.integrated.queue.controller

import com.example.integrated.queue.dto.QueueReqDto
import com.example.integrated.queue.dto.RegisterResult
import com.example.integrated.queue.service.QueueService
import com.example.integrated.util.Loggable
import jakarta.validation.Valid
import org.springframework.beans.factory.annotation.Value
import org.springframework.http.ResponseCookie
import org.springframework.http.ResponseEntity
import org.springframework.http.server.reactive.ServerHttpResponse
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.web.bind.annotation.*
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.time.Duration

@RequestMapping("/queue")
@RestController
class QueueController (
    @Value("\${SERVER_NAME}")
    private val serverName: String? = null,

    private val queueService: QueueService
): Loggable {

    companion object {
        private val TOKEN_COOKIE_MAX_AGE: Duration = Duration.ofSeconds(600)
    }

    // 대기열에 사용자 등록, wait/allow 진입 여부는 응답 enum으로 노출
    @PostMapping("/register")
    suspend fun registerUser(
        @Valid @RequestBody request: QueueReqDto,
        @AuthenticationPrincipal userId: String,
    ): RegisterResult {
        val queueType = request.queueType

        log.info { "대기열 등록 요청 : server=$serverName, userId=$userId, queueType=$queueType" }

        return queueService.registerUserToWaitQueue(queueType, userId)
    }

    // 쿠키에 토큰 전달
    @GetMapping("/create/cookie")
    suspend fun issueQueueToken(
        @RequestParam queueType: String,
        @AuthenticationPrincipal userId: String,
        response: ServerHttpResponse
    ): ResponseEntity<String> {
        val token = queueService.issueQueueToken(queueType, userId)

        val encodedName = URLEncoder.encode(userId, StandardCharsets.UTF_8)
        val cookie = ResponseCookie.from("reserve-user-access-cookie-$encodedName", token)
            .path("/")
            .maxAge(TOKEN_COOKIE_MAX_AGE)
            .build()
        response.addCookie(cookie)

        return ResponseEntity.ok("쿠키 발급 완료")
    }

    // 토큰의 유효성 판단
    // 주소는 nginx 로그에 남으므로 토큰은 헤더로 받는다
    @PostMapping("/isValidateToken")
    suspend fun isQueueTokenValid(
        @Valid @RequestBody request: QueueReqDto,
        @RequestHeader("X-Queue-Token") token: String,
        @AuthenticationPrincipal userId: String
    ): Boolean =
        queueService.isQueueTokenValid(request.queueType, userId, token)

    // 대기열 or 참가열 등록 취소
    @PostMapping("/cancel")
    suspend fun cancelReserve(
        @Valid @RequestBody request: QueueReqDto,
        @AuthenticationPrincipal userId: String,
    ): Boolean =
        queueService.cancelUser(request.queueType, userId)

    // 새로고침 시 대기열 순번을 맨 뒤로 밀기 ( 대기열에 없으면 false, no-op )
    @PostMapping("/move-to-tail")
    suspend fun moveToTail(
        @Valid @RequestBody request: QueueReqDto,
        @AuthenticationPrincipal userId: String,
    ): Boolean =
        queueService.moveToWaitQueueTail(request.queueType, userId)
}