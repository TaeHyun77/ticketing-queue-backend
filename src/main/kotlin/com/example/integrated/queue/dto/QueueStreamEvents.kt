package com.example.integrated.queue.dto

// init 시점의 앵커. rank(R0)와 그때의 절대 커서(admittedThrough=A0)를 함께 내려주면,
// 클라이언트가 이후 moved 이벤트의 admittedThrough(A)로 rank = R0 - (A - A0)를 계산한다.
data class UpdateEvent(
    val rank: Long,
    val admittedThrough: Long
)

// 승격된 누적 인원수를 브로드캐스트하고, 클라이언트가 초기 rank와 누적 승격 인원수의 차이로 현재 rank를 계산
// 절대값을 전달하므로 StateFlow의 중간 이벤트 유실에도 정확성이 유지
data class MovedEvent(
    val admittedThrough: Long,
    // 서버가 이 이벤트를 보낸 시각(epoch ms) - 클라이언트 측 전달 지연 측정용
    val emitTs: Long
)

// 차례가 되어 입장한 사용자에게 보낸다. 화면과 약속한 이벤트 이름은 confirmed
data class AdmittedEvent(
    val userId: String
)

data class CancelledEvent(
    val userId: String
)

data class ErrorEvent(
    val message: String
)
