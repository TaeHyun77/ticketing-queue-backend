package com.example.integrated.queue.service

import com.example.integrated.error.BusinessException
import com.example.integrated.error.ErrorCode
import com.example.integrated.queue.dto.RegisterResult
import com.example.integrated.queue.repository.QueueRepository
import com.example.integrated.util.Loggable
import org.springframework.http.HttpStatus
import org.springframework.stereotype.Service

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

    // 자리를 확정하고 입장 토큰을 발급한다
    suspend fun issueQueueToken(
            queueType: String,
            userId: String
    ): String {
        val expireAtMs = queueRepository.confirmAdmission(queueType, userId)
                ?: throw BusinessException(HttpStatus.BAD_REQUEST, ErrorCode.FAILED_TO_STORE_TOKEN_IN_COOKIE)

        return queueTokenProvider.issue(queueType, userId, expireAtMs)
    }

    suspend fun isQueueTokenValid(
            queueType: String,
            userId: String,
            token: String
    ): Boolean = queueTokenProvider.isValid(token, queueType, userId) && queueRepository.isAdmitted(queueType, userId)
}
