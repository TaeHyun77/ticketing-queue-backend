package com.example.integrated.queue.service

import com.example.integrated.error.BusinessException
import com.example.integrated.error.ErrorCode
import com.example.integrated.queue.dto.RegisterResult
import com.example.integrated.queue.repository.QueueRepository
import com.example.integrated.util.Loggable
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseCookie
import org.springframework.http.ResponseEntity
import org.springframework.http.server.reactive.ServerHttpResponse
import org.springframework.stereotype.Service
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.time.Duration

@Service
class QueueService(
        private val openTimeChecker: OpenTimeChecker,
        private val queueTokenProvider: QueueTokenProvider,
        private val queueRepository: QueueRepository
) : Loggable {

    suspend fun registerUserToWaitQueue(
            queueType: String,
            userId: String
    ): RegisterResult {
        openTimeChecker.validateOpen(queueType)

        val code = queueRepository.enqueueOrAllow(queueType, userId)

        return when (code) {
            -1L, -2L -> RegisterResult.ALREADY_EXISTS
            0L -> RegisterResult.REGISTERED_WAIT
            else -> RegisterResult.REGISTERED_ALLOW
        }
    }

    suspend fun cancelUser(
        queueType: String,
        userId: String
    ): Boolean = queueRepository.cancelUser(queueType, userId) != "none"

    suspend fun moveToWaitQueueTail(
        queueType: String,
        userId: String
    ): Boolean = queueRepository.moveToTail(queueType, userId) > 0

    suspend fun issueQueueToken(
            queueType: String,
            userId: String,
            response: ServerHttpResponse
    ): ResponseEntity<String> {
        val expireAtMs = queueRepository.confirmAdmission(queueType, userId)

        if (expireAtMs != null) {
            val encodedName = URLEncoder.encode(userId, StandardCharsets.UTF_8)
            val cookieName = "reserve-user-access-cookie-$encodedName"

            val token = queueTokenProvider.issue(queueType, userId, expireAtMs)

            val responseCookie = ResponseCookie.from(cookieName, token)
                    .path("/")
                    .maxAge(Duration.ofSeconds(600))
                    .build()

            response.addCookie(responseCookie)

            return ResponseEntity.ok("쿠키 발급 완료")
        } else {
            throw BusinessException(HttpStatus.BAD_REQUEST, ErrorCode.FAILED_TO_STORE_TOKEN_IN_COOKIE)
        }
    }

    suspend fun isQueueTokenValid(
            queueType: String,
            userId: String,
            token: String
    ): Boolean = queueTokenProvider.isValid(token, queueType, userId) && queueRepository.isAdmitted(queueType, userId)
}
