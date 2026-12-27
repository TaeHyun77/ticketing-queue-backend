package com.example.integrated.reserveException

enum class ErrorCode (
    val errorCode: String,
    val message: String
){
    UNKNOWN("000_UNKNOWN", "알 수 없는 에러 발생"),

    LOGIN_REQUIRED("LOGIN_REQUIRED", "로그인이 필요합니다."),

    INVALID_INPUT("INVALID_INPUT", "입력값이 올바르지 않습니다."),

    NOT_EXIST_IN_HEADER_REQUEST_KEY("NOT_EXIST_IN_HEADER_REQUEST_KEY", "REQUEST_KEY가 Header에 존재하지 않습니다."),

    FAILED_TO_STORE_TOKEN_IN_COOKIE("FAILED_TO_STORE_TOKEN_IN_COOKIE", "쿠키에 토큰 저장 실패"),

    REDIS_UNAVAILABLE("REDIS_UNAVAILABLE", "Redis 서버에 연결할 수 없습니다. 잠시 후 다시 시도해주세요."),

    RESERVATION_NOT_OPEN("RESERVATION_NOT_OPEN", "아직 예매가 시작되지 않았습니다."),

    NOT_EXIST_PERFORMANCE("NOT_EXIST_PERFORMANCE", "공연 정보를 찾을 수 없습니다."),

    RESERVE_SERVER_UNAVAILABLE("RESERVE_SERVER_UNAVAILABLE", "예매 정보를 불러오지 못했습니다. 잠시 후 다시 시도해주세요.")
}