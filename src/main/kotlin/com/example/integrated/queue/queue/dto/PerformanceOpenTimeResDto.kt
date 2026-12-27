package com.example.integrated.queue.queue.dto

// 예약 서버가 알려주는 공연의 예매 오픈 시각. 제한이 없는 공연은 openAtMs가 null
data class PerformanceOpenTimeResDto(
    val performanceId: Long?,
    val openAtMs: Long?
)
