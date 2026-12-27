package com.example.integrated.queue.queue.dto

// 사용자는 로그인 토큰으로 확인하므로 요청으로 받지 않는다
data class QueueRequest (
    val queueType: String
)
