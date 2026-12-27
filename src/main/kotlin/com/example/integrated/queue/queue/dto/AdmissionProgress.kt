package com.example.integrated.queue.queue.dto

// 공연 하나의 입장이 어디까지 진행됐는지. 둘 다 누적값이라 중간 값을 놓쳐도 최신 값 하나면 된다
data class AdmissionProgress(
    // 마지막으로 입장한 사람이 등록할 때 받은 번호
    val lastSeq: Long,
    // 지금까지 입장한 인원
    val admittedThrough: Long
)
