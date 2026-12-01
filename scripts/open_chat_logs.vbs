Set WshShell = CreateObject("WScript.Shell")
WshShell.CurrentDirectory = "D:\open-xiaoai"
WshShell.Run "D:\open-xiaoai\examples\xiaozhi\.venv\Scripts\python.exe -X utf8 D:\open-xiaoai\open_chat_logs.py", 0, False
