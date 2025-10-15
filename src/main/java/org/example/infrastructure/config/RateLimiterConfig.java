package org.example.infrastructure.config;

import org.example.application.ports.Logger;
import org.example.infrastructure.logging.Slf4jLoggerAdapter;
import org.example.infrastructure.ratelimiter.DistributedHighThroughputRateLimiter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RateLimiterConfig {

    @Bean
    public Logger rateLimiterLogger() {
        return new Slf4jLoggerAdapter(DistributedHighThroughputRateLimiter.class);
    }

}
