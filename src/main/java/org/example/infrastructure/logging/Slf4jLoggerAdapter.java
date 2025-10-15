package org.example.infrastructure.logging;

import org.example.application.ports.Logger;

public class Slf4jLoggerAdapter implements Logger {

    private final org.slf4j.Logger slf4jLogger;

    public Slf4jLoggerAdapter(Class<?> clazz) {
        this.slf4jLogger = org.slf4j.LoggerFactory.getLogger(clazz);
    }

    public Slf4jLoggerAdapter(org.slf4j.Logger slf4jLogger) {
        this.slf4jLogger = slf4jLogger;
    }

    @Override
    public void info(String message) {
        slf4jLogger.info(message);
    }

    @Override
    public void info(String message, Object... args) {
        slf4jLogger.info(message, args);
    }

    @Override
    public void warn(String message) {
        slf4jLogger.warn(message);
    }

    @Override
    public void warn(String message, Object... args) {
        slf4jLogger.warn(message, args);
    }

    @Override
    public void error(String message) {
        slf4jLogger.error(message);
    }

    @Override
    public void error(String message, Object... args) {
        slf4jLogger.error(message, args);
    }

    @Override
    public void error(String message, Throwable throwable) {
        slf4jLogger.error(message, throwable);
    }

    @Override
    public void debug(String message) {
        slf4jLogger.debug(message);
    }

    @Override
    public void debug(String message, Object... args) {
        slf4jLogger.debug(message, args);
    }
}
