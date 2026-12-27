package com.example.integrated.queue.sse.event

// 승격된 누적 인원수를 브로드캐스트하고, 클라이언트가 초기 rank와 누적 승격 인원수의 차이로 현재 rank를 계산
// 절대값을 전달하므로 StateFlow의 중간 이벤트 유실에도 정확성이 유지
data class MovedSseEvent(
    val admittedThrough: Long,
    // 서버가 이 이벤트를 보낸 시각(epoch ms) - 클라이언트 측 전달 지연 측정용
    val emitTs: Long
)
