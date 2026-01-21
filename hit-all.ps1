$ports = 5001..5005

$jobs = foreach ($port in $ports) {
    Start-Job -ScriptBlock {
        param($p)

        $url = "http://localhost:$p/api/publish-batch?count=300"
        Write-Host "Calling: $url"

        try {
            Invoke-RestMethod -Method POST -Uri $url
            Write-Host "✅ Done on port $p"
        }
        catch {
            Write-Host "❌ Failed on port $p : $($_.Exception.Message)"
        }
    } -ArgumentList $port
}

Wait-Job $jobs
Receive-Job $jobs
Remove-Job $jobs
