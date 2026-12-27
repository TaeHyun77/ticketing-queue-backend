package com.example.integrated.queue.queue.dto

data class WaitPosition(
    // 앞에서부터 센 순번 ( 1부터 )
    val rank: Long,
    // 등록할 때 받은 번호. 입장이 이 번호를 지나면 차례가 된 것이다
    val seq: Long,
    // 순번을 셀 때까지 입장한 인원
    val admittedThrough: Long
)
