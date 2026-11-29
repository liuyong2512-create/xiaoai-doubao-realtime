$ErrorActionPreference = 'Continue'
$binDir = 'D:\open-xiaoai\Amlogic_Flash_Tool_v6.0.0\Amlogic_Flash_Tool_v6.0.0\bin'
Set-Location $binDir
$logFile = 'D:\open-xiaoai\flash_run.log'
Set-Content -Path $logFile -Value "[$(Get-Date -Format 'HH:mm:ss')] 开始监听 LX06 上电（最长 120 秒）..."

$connected = $false
$start = Get-Date
while (((Get-Date) - $start).TotalSeconds -lt 120) {
    $out = (& .\update.exe identify 2>&1 | Out-String).Trim()
    if ($out -match 'This firmware version is') {
        Add-Content -Path $logFile -Value "[$(Get-Date -Format 'HH:mm:ss')] SUCCESS: $out"
        Write-Host "✅ 成功识别到 LX06！$out"
        $connected = $true
        break
    } elseif ($out -and $out -ne 'can not find device') {
        Add-Content -Path $logFile -Value "[$(Get-Date -Format 'HH:mm:ss')] INFO: $out"
    }
    Start-Sleep -Milliseconds 50
}

if (-not $connected) {
    Add-Content -Path $logFile -Value "[$(Get-Date -Format 'HH:mm:ss')] TIMEOUT"
    Write-Host '❌ 120 秒内未检测到 LX06。'
    exit 1
}

foreach ($cmd in @(
    'setenv bootdelay 15',
    'setenv boot_part boot0',
    'saveenv'
)) {
    Add-Content -Path $logFile -Value "[$(Get-Date -Format 'HH:mm:ss')] bulkcmd: $cmd"
    $r = (& .\update.exe bulkcmd $cmd 2>&1 | Out-String).Trim()
    Add-Content -Path $logFile -Value "  -> $r"
    Write-Host "bulkcmd [$cmd] -> $r"
    Start-Sleep -Milliseconds 200
}

Add-Content -Path $logFile -Value "[$(Get-Date -Format 'HH:mm:ss')] Flashing system0..."
Write-Host '正在向 system0 刷入 root_patched.squashfs...'
$rFlash = (& .\update.exe partition system0 root_patched.squashfs 2>&1 | Out-String).Trim()
$code = $LASTEXITCODE
Add-Content -Path $logFile -Value "[$(Get-Date -Format 'HH:mm:ss')] Flash exit=$code | $rFlash"
Write-Host "Flash exit=$code"
Write-Host $rFlash
exit $code
