# application-logging Specification

## Purpose
Make the application's own log messages visible in the service output, without personal data or notification content.

## Requirements

### Requirement: Application Log Lines Reach the Container Log
The API SHALL configure its own loggers once at startup, at INFO, to write to standard error with the time, level and logger name. Each line SHALL appear once. The web server's access log and other libraries' loggers SHALL stay as they were.

#### Scenario: Ignored notification under plain uvicorn
- **WHEN** the API runs under uvicorn without a logging configuration and ignores a notification
- **THEN** exactly one line SHALL state INFO, the package and the reason code

#### Scenario: Startup runs again
- **WHEN** the application starts twice in one process
- **THEN** each log line SHALL still appear once

### Requirement: Log Lines Carry No Personal Content
Application log lines SHALL carry identifiers, counts, reason codes and exception types only. They SHALL NOT carry notification text, names, amounts, tokens, model output or an exception's message.

#### Scenario: Worker failure
- **WHEN** the notification worker's loop fails with an unexpected exception
- **THEN** one warning SHALL name the exception type and SHALL NOT contain its message

#### Scenario: Malformed package name
- **WHEN** a client sends text with line breaks as the package name
- **THEN** the log line SHALL say `invalid` instead of the value
