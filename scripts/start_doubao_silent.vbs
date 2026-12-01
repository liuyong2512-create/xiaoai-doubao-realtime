Set WshShell = CreateObject("WScript.Shell")
WshShell.CurrentDirectory = "D:\open-xiaoai"
WshShell.Run "cmd /c D:\open-xiaoai\examples\xiaozhi\.venv\Scripts\python.exe -X utf8 -u D:\open-xiaoai\doubao_server.py >> D:\open-xiaoai\doubao_service.log 2>&1", 0, False
