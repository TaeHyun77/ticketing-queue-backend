package com.example.integrated.reserveException

data class ErrorCodeDto(
    val code: String,
    val message: String,
    val detail: String?
) {
    companion object {
        fun from(errorCode: ErrorCode): ErrorCodeDto =
            ErrorCodeDto(code = errorCode.errorCode, message = errorCode.message, detail = null)

        fun from(ex: ReserveException): ErrorCodeDto =
            from(ex.errorCode).copy(detail = ex.details)
    }
}
