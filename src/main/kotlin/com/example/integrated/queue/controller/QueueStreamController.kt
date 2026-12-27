package com.example.integrated.queue.controller

import com.example.integrated.queue.service.QueueStreamService
import com.example.integrated.util.Loggable
import org.springframework.http.MediaType
import org.springframework.http.codec.ServerSentEvent
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import reactor.core.publisher.Flux

@RequestMapping("/queue")
@RestController
class QueueStreamController(
    private val queueStreamService: QueueStreamService
): Loggable {

    @GetMapping("/stream", produces = [MediaType.TEXT_EVENT_STREAM_VALUE])
    fun streamQueue(
        @RequestParam queueType: String,
        @AuthenticationPrincipal userId: String,
    ): Flux<ServerSentEvent<String>> {
        return queueStreamService.streamQueueEvents(queueType, userId)
    }
}
