Set WshShell = CreateObject("WScript.Shell")
WshShell.CurrentDirectory = "D:\open-xiaoai"
WshShell.Run "cmd /c set PYTHONUNBUFFERED=1 && D:\open-xiaoai\examples\xiaozhi\.venv\Scripts\python.exe D:\open-xiaoai\doubao_server.py >> D:\open-xiaoai\doubao_service.log 2>&1", 0, False
