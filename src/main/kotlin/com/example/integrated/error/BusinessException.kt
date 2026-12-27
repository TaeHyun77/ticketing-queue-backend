package com.example.integrated.error

import org.springframework.http.HttpStatus

class BusinessException(
    val status: HttpStatus,
    val errorCode: ErrorCode,
    val details: String? = null

): RuntimeException() {
}