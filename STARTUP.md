# 项目启动说明

这份文档用于固定本项目的启动流程。以后启动时按这里执行，不再临时更换 Java、不反复尝试端口，也不展开中间件说明。

## 固定环境

- 后端端口：`8080`
- 前端端口：`5173`
- 后端 Java：`E:\Env\java\jdk-21.0.8+9`
- 后端 Jar：`backend\target\short-video-platform-0.0.1-SNAPSHOT.jar`
- 日志目录：`.runlogs`

后端是 Spring Boot 3.3.5，要求 Java 21。启动时固定使用上面的 JDK 21，不要改成其他 Java。

## 后端构建

只有后端代码改过，或者 `backend\target\short-video-platform-0.0.1-SNAPSHOT.jar` 不存在时，才需要重新构建。

在项目根目录执行：

```powershell
cd backend
$env:JAVA_HOME="E:\Env\java\jdk-21.0.8+9"
$env:Path="$env:JAVA_HOME\bin;$env:Path"
mvn -DskipTests package
cd ..
```

## 后端启动

然后启动后端：

```powershell
New-Item -ItemType Directory -Force .runlogs | Out-Null
Start-Process -FilePath "E:\Env\java\jdk-21.0.8+9\bin\java.exe" `
  -ArgumentList "-jar target\short-video-platform-0.0.1-SNAPSHOT.jar" `
  -WorkingDirectory "$PWD\backend" `
  -RedirectStandardOutput "$PWD\.runlogs\backend.out.log" `
  -RedirectStandardError "$PWD\.runlogs\backend.err.log" `
  -WindowStyle Hidden
```

如果只是重启后端，先查 8080 端口：

```powershell
netstat -ano | Select-String ':8080'
```

如果有 `LISTENING`，记录最后一列 PID，然后停止：

```powershell
Stop-Process -Id <PID> -Force
```

再执行上面的 `Start-Process` 启动命令。

## 前端启动

在项目根目录执行：

```powershell
npm run dev
```

浏览器打开：

```text
http://localhost:5173
```

## 启动验证

后端业务接口检查：

```powershell
Invoke-WebRequest -Uri "http://localhost:8080/api/videos/feed?userId=1&scene=home" -UseBasicParsing
```

正常结果应是 `StatusCode : 200`。

前端页面检查：

```powershell
Invoke-WebRequest -Uri "http://localhost:5173" -UseBasicParsing
```

正常结果应是 `StatusCode : 200`。

端口检查：

```powershell
netstat -ano | Select-String ':8080|:5173'
```

## 启动时不要做的事

- 不要临时换 Java 版本，本项目固定 Java 21。
- 不要为了启动修改 `application.yml` 里的数据库、MinIO、Redis、DeepSeek 配置。
- 不要反复尝试 3000、8000 等其他端口，前端固定 `5173`，后端固定 `8080`。
- 不要用 `java -jar` 随手启动后端，统一用上面的 `Start-Process`，日志才会写到 `.runlogs`。
- 后端没起来时，先看 `.runlogs\backend.err.log`，不要先改配置。

## 常用日志

查看后端启动日志：

```powershell
Get-Content .runlogs\backend.out.log -Tail 120
Get-Content .runlogs\backend.err.log -Tail 120
```

查看前端日志：

```powershell
Get-Content .runlogs\frontend.out.log -Tail 120
Get-Content .runlogs\frontend.err.log -Tail 120
```
