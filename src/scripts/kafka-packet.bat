@echo off
setlocal

for %%I in ("%~dp0..") do set "APP_HOME=%%~fI"
set "JAR="
for %%J in ("%APP_HOME%\lib\kafka-transfer-*.jar") do if not defined JAR if exist "%%~fJ" set "JAR=%%~fJ"
if not defined JAR (
    echo Application JAR not found under "%APP_HOME%\lib" 1>&2
    exit /b 1
)

if defined KAFKA_TRANSFER_CONFIG (
    set "CONFIG=%KAFKA_TRANSFER_CONFIG%"
) else (
    set "CONFIG=%APP_HOME%\conf\application.yml"
)
if not exist "%CONFIG%" (
    echo Configuration file not found: "%CONFIG%" 1>&2
    exit /b 1
)

if defined KAFKA_PACKET_LOG_DIR (
    set "LOG_DIR=%KAFKA_PACKET_LOG_DIR%"
) else (
    set "LOG_DIR=%APP_HOME%\logs"
)
if not exist "%LOG_DIR%" mkdir "%LOG_DIR%" 2>nul
if not exist "%LOG_DIR%" (
    echo Could not create log directory: "%LOG_DIR%" 1>&2
    exit /b 1
)

if defined KAFKA_PACKET_TEMP_DIR (
    set "TEMP_DIR=%KAFKA_PACKET_TEMP_DIR%"
) else (
    if defined TEMP (
        set "TEMP_DIR=%TEMP%"
    ) else (
        set "TEMP_DIR=%APP_HOME%\tmp"
    )
)

if defined JAVA_HOME (
    set "JAVA_BIN=%JAVA_HOME%\bin\java.exe"
    if not exist "%JAVA_BIN%" (
        echo Java executable not found: "%JAVA_BIN%" 1>&2
        exit /b 1
    )
) else (
    set "JAVA_BIN=java"
    where java >nul 2>&1
    if errorlevel 1 (
        echo Java 21 or newer was not found. Set JAVA_HOME or add java to PATH. 1>&2
        exit /b 1
    )
)

if exist "%APP_HOME%\conf\logback.xml" (
    "%JAVA_BIN%" "-Dkafka.transfer.config=%CONFIG%" "-Dkafka.transfer.log.dir=%LOG_DIR%" "-Dkafka.transfer.temp.dir=%TEMP_DIR%" "-Dlogback.configurationFile=%APP_HOME%\conf\logback.xml" -jar "%JAR%" %*
) else (
    "%JAVA_BIN%" "-Dkafka.transfer.config=%CONFIG%" "-Dkafka.transfer.log.dir=%LOG_DIR%" "-Dkafka.transfer.temp.dir=%TEMP_DIR%" -jar "%JAR%" %*
)
exit /b %ERRORLEVEL%
