package com.example.integrated.queue.queue.dto

data class QueueChangePayload(
    val queueType: String,
    val event: String,
    // 팬아웃 시 구독자마다 "내가 포함됐나"를 확인하므로 Set으로 둔다 — List면 이벤트당 O(구독자 수 × 승격 인원) 탐색이 된다
    val ids: Set<String>,
    // 이 큐에서 지금까지 승격된 누적 인원, 클라이언트는 rank = R0 - (admittedThrough - A0)로 자기 순번을 계산합니다.
    // 절대값이라 StateFlow conflation으로 중간 값이 유실돼도 최신 값 하나로 정확도가 유지됩니다.
    val admittedThrough: Long = 0,
    // 발행 시각(epoch ms). 클라이언트가 수신 시각과 비교해 발행→수신 E2E 지연을 잰다 — 전원이 똑같이 늦는 지연은 수신 시각 간 폭만으로는 드러나지 않는다
    val emitTs: Long = 0
) {
    // StateFlow는 구독자마다 이전 값과 새 값을 equals로 비교한다. 생성된 equals는 선언 순서대로 비교해 승격 인원만큼 도는
    // ids 비교가 먼저 실행되므로(2만 연결 JFR에서 CPU 약 19%), 이벤트마다 달라지는 스칼라를 먼저 비교해 바로 끝낸다.
    // 비교 대상 필드는 생성된 equals와 같고 순서만 다르다 — hashCode는 생성된 것을 그대로 쓴다
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is QueueChangePayload) return false
        return admittedThrough == other.admittedThrough &&
            emitTs == other.emitTs &&
            event == other.event &&
            queueType == other.queueType &&
            ids == other.ids
    }
}
