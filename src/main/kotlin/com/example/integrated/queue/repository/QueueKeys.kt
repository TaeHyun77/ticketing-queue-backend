package com.example.integrated.queue.repository

// 대기열이 쓰는 Redis 키. 이미 이 이름으로 저장된 값이 있으므로, 바꾸면 기다리던 사람을 찾지 못한다
object QueueKeys {

    // refill-quota.lua가 공연마다 키를 직접 만들 때 쓴다
    const val ALLOW_QUEUE_SUFFIX = ":user-queue:allow"
    const val UNCONFIRMED_QUEUE_SUFFIX = ":user-queue:unconfirmed"

    const val ACTIVE_QUEUES = "active-allow-queue"
    const val ADMISSION_QUOTA = "queue:admission-quota"
    const val SCHEDULING_LOCK = "scheduling-key"

    fun waitQueue(queueType: String) = "$queueType:user-queue:wait"

    fun allowQueue(queueType: String) = "$queueType$ALLOW_QUEUE_SUFFIX"

    // 입장했지만 아직 토큰을 받지 않은 사람
    fun unconfirmedQueue(queueType: String) = "$queueType$UNCONFIRMED_QUEUE_SUFFIX"

    // 등록할 때 마지막으로 나눠 준 번호
    fun registeredSeq(queueType: String) = "queue:seq:$queueType"

    // 마지막으로 입장한 사람의 번호
    fun admittedSeq(queueType: String) = "queue:admitted-seq:$queueType"

    // 지금까지 입장한 인원
    fun admittedCount(queueType: String) = "queue:admitted:$queueType"
}
