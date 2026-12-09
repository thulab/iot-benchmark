@REM
@REM Licensed to the Apache Software Foundation (ASF) under one
@REM or more contributor license agreements.  See the NOTICE file
@REM distributed with this work for additional information
@REM regarding copyright ownership.  The ASF licenses this file
@REM to you under the Apache License, Version 2.0 (the
@REM "License"); you may not use this file except in compliance
@REM with the License.  You may obtain a copy of the License at
@REM
@REM     http://www.apache.org/licenses/LICENSE-2.0
@REM
@REM Unless required by applicable law or agreed to in writing,
@REM software distributed under the License is distributed on an
@REM "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
@REM KIND, either express or implied.  See the License for the
@REM specific language governing permissions and limitations
@REM under the License.
@REM

@echo off
setlocal
if not defined BENCHMARK_HOME set "BENCHMARK_HOME=%~dp0."
if not defined MAIN_CLASS set "MAIN_CLASS=cn.edu.tsinghua.iot.benchmark.App"
set "BENCHMARK_CONF=%BENCHMARK_HOME%\conf"
set "JAVA=java.exe"
if defined JAVA_HOME set "JAVA=%JAVA_HOME%\bin\java.exe"
set "JVM_HEAP_MIN="
set "JVM_HEAP_MAX="

:args
if "%~1"=="" goto startup
if /i "%~1"=="-h" goto help
if /i "%~1"=="--help" goto help
if /i "%~1"=="-cf" goto config
if /i "%~1"=="-heapsize" goto heap_min
if /i "%~1"=="-maxheapsize" goto heap_max
echo Unknown argument: "%~1" 1>&2
exit /b 1

:config
if "%~2"=="" goto missing
set "BENCHMARK_CONF=%~f2"
goto next

:heap_min
if "%~2"=="" goto missing
set "JVM_HEAP_MIN=-Xms%~2"
goto next

:heap_max
if "%~2"=="" goto missing
set "JVM_HEAP_MAX=-Xmx%~2"
goto next

:next
shift
shift
goto args

:startup
if not exist "%BENCHMARK_CONF%\config.properties" (
  echo Configuration file not found: "%BENCHMARK_CONF%\config.properties" 1>&2
  exit /b 1
)
set "CLASSPATH=%BENCHMARK_HOME%\lib\*;%BENCHMARK_CONF%"
if not exist "%BENCHMARK_HOME%\lib\core\" goto launch
set "CLASSPATH="
for /f "usebackq delims=" %%C in (`^""%JAVA%" -cp "%BENCHMARK_HOME%\lib\core\*" cn.edu.tsinghua.iot.benchmark.DistributionClasspath "%BENCHMARK_CONF%" "%BENCHMARK_HOME%\lib"^"`) do set "CLASSPATH=%%C"
if not defined CLASSPATH exit /b 1

:launch
"%JAVA%" -ea -Duser.timezone=GMT+8 "-Dlogback.configurationFile=%BENCHMARK_CONF%\logback.xml" -Dfile.encoding=UTF-8 %JVM_HEAP_MIN% %JVM_HEAP_MAX% -cp "%CLASSPATH%" %MAIN_CLASS% -cf "%BENCHMARK_CONF%"
exit /b %ERRORLEVEL%

:missing
echo "%~1" requires a value. 1>&2
exit /b 1

:help
echo Usage: benchmark.bat [-cf configuration_directory] [-heapsize HEAP_SIZE] [-maxheapsize MAX_HEAP_SIZE]
exit /b 0
