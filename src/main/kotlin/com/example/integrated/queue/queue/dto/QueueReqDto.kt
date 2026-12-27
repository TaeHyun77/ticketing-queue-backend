package com.example.integrated.queue.queue.dto

import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Size

// "performance_{공연 ID}" 형식이라 공연 ID가 가장 길어도 31자
private const val QUEUE_TYPE_MAX_LENGTH = 50

// 사용자는 로그인 토큰으로 확인하므로 요청으로 받지 않음
data class QueueReqDto (
    @field:NotBlank(message = "대기열 이름을 입력해 주세요.")
    @field:Size(max = QUEUE_TYPE_MAX_LENGTH, message = "대기열 이름은 {max}자 이하로 입력해 주세요.")
    val queueType: String
)
