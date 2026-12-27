package com.example.integrated.queue.queue.dto

data class QueueChangePayload(
    val queueType: String,
    val event: String,
    val ids: Set<String>,
    val admittedThrough: Long = 0,
    val emitTs: Long = 0
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is QueueChangePayload) return false
        return admittedThrough == other.admittedThrough &&
            emitTs == other.emitTs &&
            event == other.event &&
            queueType == other.queueType &&
            ids == other.ids
    }

    override fun hashCode(): Int {
        var result = admittedThrough.hashCode()
        result = 31 * result + emitTs.hashCode()
        result = 31 * result + queueType.hashCode()
        result = 31 * result + event.hashCode()
        result = 31 * result + ids.hashCode()
        return result
    }
}