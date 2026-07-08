//package com.pac.reactive_grpc.config;
//
//import io.github.resilience4j.ratelimiter.RateLimiter;
//import io.github.resilience4j.ratelimiter.RateLimiterConfig;
//import io.github.resilience4j.ratelimiter.RateLimiterRegistry;
//import org.springframework.context.annotation.Bean;
//import org.springframework.context.annotation.Configuration;
//
//import java.time.Duration;
//
//@Configuration
//public class ResilienceConfig {
//
//    @Bean
//    public RateLimiter paymentRateLimiter() {
//        RateLimiterConfig config = RateLimiterConfig.custom()
//                .limitForPeriod(10000) // Allow 5 requests...
//                .limitRefreshPeriod(Duration.ofMillis(250)) // ...every 1 second
//                .timeoutDuration(Duration.ZERO) // Fail fast (Load shedding)
//                .build();
//
//        RateLimiterRegistry registry = RateLimiterRegistry.of(config);
//        return registry.rateLimiter("payment-service-limiter");
//    }
//}
