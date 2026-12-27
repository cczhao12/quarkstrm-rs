@echo off
cd /d "%~dp0"
set QSTRM_PORT=28090
set "EXE=quarkstrm.exe"
if not exist "%EXE%" set "EXE=target\release\quarkstrm.exe"
if not exist "%EXE%" (
  echo 未找到 quarkstrm.exe，请先执行 cargo build --release 或下载 Release 包放到本目录。
  pause
  exit /b 1
)
echo.
echo   QuarkStrm - 夸克网盘 STRM 媒体库 (Rust)
echo   Local : http://localhost:28090/
echo   LAN   : http://THIS-PC-IP:28090/
echo.
echo   第一次打开网页后，先粘贴夸克 Cookie 并设置基础地址。
echo   Keep this window open while running. Press Ctrl+C to stop.
echo.
"%EXE%"
pause
