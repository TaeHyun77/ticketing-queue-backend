package com.example.integrated

import org.junit.jupiter.api.Test
import org.springframework.boot.test.context.SpringBootTest

@SpringBootTest(
	properties = [
		"queue.token.secret=queue-token-secret-for-test-0123456789",
		"login.token.secret=login-token-secret-for-test-0123456789"
	]
)
class IntegratedApplicationTests {

	@Test
	fun contextLoads() {
	}

}
