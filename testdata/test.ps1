# DOS M4 test run. Start the API and the worker first, then:
#   powershell -ExecutionPolicy Bypass -File testdata/test.ps1
$base = "http://localhost:8080"
$json = "application/json"

Write-Host "`n1. health" -ForegroundColor Cyan
Invoke-RestMethod "$base/health"

Write-Host "`n2. create 1 email job" -ForegroundColor Cyan
$email = Invoke-RestMethod -Method Post "$base/jobs" -ContentType $json -InFile "testdata/email.json"
"created job $($email.id) ($($email.status))"

Write-Host "`n3. create 10 sleep jobs (2s each)" -ForegroundColor Cyan
$ids = 1..10 | ForEach-Object {
    (Invoke-RestMethod -Method Post "$base/jobs" -ContentType $json -InFile "testdata/sleep.json").id
}
"created jobs: $ids"

Write-Host "`n4. create 1 fail job" -ForegroundColor Cyan
$fail = Invoke-RestMethod -Method Post "$base/jobs" -ContentType $json -InFile "testdata/fail.json"
"created job $($fail.id)"

Write-Host "`n5. client tries to set status (expect 400)" -ForegroundColor Cyan
try { Invoke-RestMethod -Method Post "$base/jobs" -ContentType $json -InFile "testdata/bad.json" }
catch { "got HTTP $($_.Exception.Response.StatusCode.value__)" }

Write-Host "`n6. job that doesn't exist (expect 404)" -ForegroundColor Cyan
try { Invoke-RestMethod "$base/jobs/999999" }
catch { "got HTTP $($_.Exception.Response.StatusCode.value__)" }

Write-Host "`nwaiting 8s for the workers..." -ForegroundColor Yellow
Start-Sleep -Seconds 8

Write-Host "`n7. final status of every job created" -ForegroundColor Cyan
"{0,-5} {1,-6} {2,-8} {3,-9} {4}" -f "id", "type", "status", "attempts", "last_error"
(@($email.id) + $ids + @($fail.id)) | ForEach-Object {
    $j = Invoke-RestMethod "$base/jobs/$_"
    "{0,-5} {1,-6} {2,-8} {3,-9} {4}" -f $j.id, $j.type, $j.status, $j.attempts, $j.last_error
}
Write-Host "`nexpected: email + 10 sleep = done, fail = dead with last_error" -ForegroundColor Green