# DOS M6 + M7 test. Start the API and the worker first, then:
#   powershell -ExecutionPolicy Bypass -File testdata/m7.ps1
$base = "http://localhost:8080"
$json = "application/json"
$dir  = $PSScriptRoot

function New-Job($file) {
    Invoke-RestMethod -Method Post "$base/jobs" -ContentType $json -InFile "$dir/$file"
}

Write-Host "`n1. timeout job: sleeps 5s but only allowed 2s (expect retries, then dead)" -ForegroundColor Cyan
$t = New-Job "timeout.json"; "job $($t.id)"

Write-Host "`n2. permanent failure: email with no 'to' (expect dead on attempt 1, no retries)" -ForegroundColor Cyan
$p = New-Job "permanent.json"; "job $($p.id)"

Write-Host "`n3. always-fail job, max_attempts 4 (expect 4 attempts with growing delays, then dead)" -ForegroundColor Cyan
$f = New-Job "fail.json"; "job $($f.id)"

Write-Host "`n4. 10 flaky jobs, max_attempts 5 (expect almost all done after some retries)" -ForegroundColor Cyan
$flaky = 1..10 | ForEach-Object { (New-Job "flaky.json").id }
"jobs $flaky"

Write-Host "`nwaiting 25s - watch the worker terminal for 'retry ... in ...' lines" -ForegroundColor Yellow
Start-Sleep -Seconds 25

Write-Host "`n5. final status" -ForegroundColor Cyan
"{0,-5} {1,-6} {2,-7} {3,-9} {4}" -f "id", "type", "status", "attempts", "last_error"
(@($t.id, $p.id, $f.id) + $flaky) | ForEach-Object {
    $j = Invoke-RestMethod "$base/jobs/$_"
    "{0,-5} {1,-6} {2,-7} {3,-9} {4}" -f $j.id, $j.type, $j.status, "$($j.attempts)/$($j.max_attempts)", $j.last_error
}
Write-Host "`nexpected: timeout = dead 3/3 'timed out after 2s' | permanent = dead 1/3 | fail = dead 4/4 | flaky = mostly done" -ForegroundColor Green