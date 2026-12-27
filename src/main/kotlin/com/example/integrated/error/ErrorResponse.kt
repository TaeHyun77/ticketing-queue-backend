package com.example.integrated.error

data class ErrorResponse(
    val code: String,
    val message: String,
    val detail: String?
) {
    companion object {
        fun from(errorCode: ErrorCode): ErrorResponse =
            ErrorResponse(code = errorCode.errorCode, message = errorCode.message, detail = null)

        fun from(ex: BusinessException): ErrorResponse =
            from(ex.errorCode).copy(detail = ex.details)
    }
}
