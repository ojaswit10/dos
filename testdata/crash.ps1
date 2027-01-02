# DOS M8 test: kill a worker mid-job and watch the job get recovered.
# Start the API and ONE worker first (default settings), then:
#   powershell -ExecutionPolicy Bypass -File testdata/crash.ps1
$base = "http://localhost:8080"
$json = "application/json"

function Get-DosJob($id) { Invoke-RestMethod "$base/jobs/$id" }
function Show-Job($j) {
    "{0}  {1,-8} {2,-9} {3,-22} {4}" -f (Get-Date -Format "HH:mm:ss"), $j.status, "$($j.attempts)/$($j.max_attempts)", $j.locked_by, $j.last_error
}

Write-Host "`n1. create a 40s sleep job" -ForegroundColor Cyan
$id = (Invoke-RestMethod -Method Post "$base/jobs" -ContentType $json -InFile "$PSScriptRoot/crash.json").id
"job $id"

Write-Host "`n2. wait for a worker to claim it" -ForegroundColor Cyan
$deadline = (Get-Date).AddSeconds(15)
do {
    Start-Sleep -Milliseconds 500
    $j = Get-DosJob $id
} while ($j.status -eq "queued" -and (Get-Date) -lt $deadline)
if ($j.status -ne "running") {
    Write-Host "job is '$($j.status)', not running - is the worker started?" -ForegroundColor Red
    exit 1
}
Show-Job $j
$first = $j.locked_by

Write-Host "`n3. NOW KILL THE WORKER (within 40s). In another terminal:" -ForegroundColor Yellow
Write-Host "     Stop-Process -Name worker -Force"
Write-Host "   then start it again:"
Write-Host "     go run ./cmd/worker"

Write-Host "`n4. watching the job (requeued about 30-45s after the kill)" -ForegroundColor Cyan
"{0,-8}  {1,-8} {2,-9} {3,-22} {4}" -f "time", "status", "attempts", "locked_by", "last_error"
$last = ""
$recovered = $false
$deadline = (Get-Date).AddMinutes(5)
while ((Get-Date) -lt $deadline) {
    $j = Get-DosJob $id
    $now = "$($j.status)|$($j.attempts)|$($j.locked_by)"
    if ($now -ne $last) { Show-Job $j; $last = $now }
    if ($j.last_error -like "worker lost*") { $recovered = $true }
    if ($j.status -eq "done" -or $j.status -eq "dead") { break }
    Start-Sleep -Milliseconds 500
}

if ($recovered -and $j.status -eq "done") {
    Write-Host "`nPASS: $first was lost, the job was requeued and finished on attempt $($j.attempts)" -ForegroundColor Green
} elseif ($j.status -eq "done") {
    Write-Host "`nthe job finished without a crash - the worker was not killed in time, run this again" -ForegroundColor Yellow
    exit 1
} else {
    Write-Host "`nFAIL: job ended as '$($j.status)' - is a worker running again?" -ForegroundColor Red
    exit 1
}
