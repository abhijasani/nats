# ===============================
# Benchmark Configuration
# ===============================
$Count = 5s00000
$Iterations = 10
$ProducerUrl = "http://localhost:5001/api/publish-batch?count=$Count"
$ConsumerStatsUrl = "http://localhost:5002/api/stats"
$ConsumerClearUrl = "http://localhost:5002/api/messages"

# Docker container name or ID for NATS server (change this manually if needed)
$NatsContainerId = "0f6b6aaa07a58ea6d44271de2a49fea2dcb5baf6ee7549488963db39fadd26fb"

# Arrays to store metrics
$durations = @()
$cpuUsages = @()
$memoryUsages = @()
$cpuDeltas = @()
$memoryDeltas = @()
$messagesReceived = @()
$messagesLost = @()
$lossPercentages = @()
$avgLatencies = @()
$connectionCounts = @()

Write-Host "==============================="
Write-Host "Starting NATS Benchmark Test (Docker NATS Server)"
Write-Host "Messages per iteration: $Count"
Write-Host "Total iterations: $Iterations"
Write-Host "Producer URL: $ProducerUrl"
Write-Host "Consumer Stats URL: $ConsumerStatsUrl"
Write-Host "NATS Container: $NatsContainerId"
Write-Host "==============================="

# Function to get NATS Docker container stats
function Get-NatsDockerStats {
    try {
        # Get docker stats for the NATS container (no-stream for single snapshot)
        $statsOutput = docker stats $NatsContainerId --no-stream --format "{{.CPUPerc}},{{.MemUsage}},{{.MemPerc}},{{.PIDs}}" 2>$null
        
        if ($statsOutput) {
            $parts = $statsOutput -split ","
            
            # Parse CPU (remove % sign)
            $cpuStr = $parts[0] -replace '%', ''
            $cpu = [double]$cpuStr
            
            # Parse Memory (format: "123.4MiB / 456.7GiB")
            $memParts = $parts[1] -split '/'
            $memUsed = $memParts[0].Trim()
            
            # Convert memory to MB
            $memoryMB = 0
            if ($memUsed -match '([\d.]+)\s*GiB') {
                $memoryMB = [double]$matches[1] * 1024
            } elseif ($memUsed -match '([\d.]+)\s*MiB') {
                $memoryMB = [double]$matches[1]
            } elseif ($memUsed -match '([\d.]+)\s*KiB') {
                $memoryMB = [double]$matches[1] / 1024
            }
            
            # Parse Memory Percentage (remove % sign)
            $memPercStr = $parts[2] -replace '%', ''
            $memPerc = [double]$memPercStr
            
            # Parse PIDs
            $pids = [int]$parts[3]
            
            return @{
                CPU = [math]::Round($cpu, 2)
                Memory = [math]::Round($memoryMB, 2)
                MemoryPercent = [math]::Round($memPerc, 2)
                PIDs = $pids
                ContainerId = $NatsContainerId
            }
        }
    } catch {
        Write-Host "Warning: Could not get Docker stats: $_" -ForegroundColor Yellow
    }
    
    return $null
}

# Function to check if NATS container is running
function Test-NatsContainer {
    try {
        $status = docker inspect -f '{{.State.Running}}' $NatsContainerId 2>$null
        return $status -eq "true"
    } catch {
        return $false
    }
}

# Alias for consistency with the rest of the script
function Get-NatsStats {
    return Get-NatsDockerStats
}

# Function to get NATS monitoring stats (if monitoring port is enabled)
function Get-NatsMonitoringStats {
    try {
        # Default NATS monitoring port is 8222
        $connzResponse = Invoke-RestMethod -Uri "http://localhost:8222/connz" -TimeoutSec 5 -ErrorAction SilentlyContinue
        $varzResponse = Invoke-RestMethod -Uri "http://localhost:8222/varz" -TimeoutSec 5 -ErrorAction SilentlyContinue
        
        return @{
            Connections = $connzResponse.num_connections
            TotalConnections = $connzResponse.total
            InMsgs = $varzResponse.in_msgs
            OutMsgs = $varzResponse.out_msgs
            InBytes = $varzResponse.in_bytes
            OutBytes = $varzResponse.out_bytes
            SlowConsumers = $varzResponse.slow_consumers
            Subscriptions = $varzResponse.subscriptions
        }
    } catch {
        # Monitoring might not be enabled
        return $null
    }
}

# Function to get consumer stats
function Get-ConsumerStats {
    try {
        $stats = Invoke-RestMethod -Uri $ConsumerStatsUrl -TimeoutSec 10 -ErrorAction Stop
        return $stats
    } catch {
        Write-Host "Warning: Could not get consumer stats: $_" -ForegroundColor Yellow
        return $null
    }
}

# Function to clear consumer messages
function Clear-ConsumerMessages {
    try {
        Invoke-RestMethod -Uri $ConsumerClearUrl -Method DELETE -TimeoutSec 10 -ErrorAction Stop | Out-Null
        Write-Host "Consumer messages cleared" -ForegroundColor Cyan
    } catch {
        Write-Host "Warning: Could not clear consumer messages: $_" -ForegroundColor Yellow
    }
}

# ===============================
# Initial Setup
# ===============================
Write-Host "`nChecking NATS Docker container status..." -ForegroundColor Cyan

# Check if container is running
if (Test-NatsContainer) {
    Write-Host "NATS Docker Container Running!" -ForegroundColor Green
    Write-Host "  Container: $NatsContainerId"
    
    $initialNatsStats = Get-NatsStats
    if ($initialNatsStats) {
        Write-Host "  CPU: $($initialNatsStats.CPU)%"
        Write-Host "  Memory: $($initialNatsStats.Memory) MB"
        Write-Host "  Memory %: $($initialNatsStats.MemoryPercent)%"
        Write-Host "  PIDs: $($initialNatsStats.PIDs)"
    }
} else {
    Write-Host "WARNING: NATS Docker container '$NatsContainerId' not found or not running!" -ForegroundColor Red
    Write-Host "Make sure to start it with: docker-compose up -d nats" -ForegroundColor Yellow
}

$natsMonitoring = Get-NatsMonitoringStats
if ($natsMonitoring) {
    Write-Host "NATS Monitoring Enabled - Connections: $($natsMonitoring.Connections)" -ForegroundColor Green
} else {
    Write-Host "NATS Monitoring not available (run nats-server with -m 8222 to enable)" -ForegroundColor Yellow
}

# Clear consumer messages before starting
Write-Host "`nClearing consumer messages before benchmark..." -ForegroundColor Cyan
Clear-ConsumerMessages
Start-Sleep -Seconds 1

# Get initial consumer state
$initialConsumerStats = Get-ConsumerStats
$initialMessageCount = if ($initialConsumerStats) { $initialConsumerStats.totalMessages } else { 0 }
Write-Host "Initial consumer message count: $initialMessageCount"

# ===============================
# Main Benchmark Loop
# ===============================
for ($i = 1; $i -le $Iterations; $i++) {
    Write-Host "`n===============================`n"
    Write-Host "--- Iteration $i of $Iterations ---" -ForegroundColor Yellow
    
    # Get messages BEFORE this iteration
    $beforeStats = Get-ConsumerStats
    $messagesBefore = if ($beforeStats) { $beforeStats.totalMessages } else { 0 }
    
    # Capture NATS stats before the call
    $statsBefore = Get-NatsStats
    $natsMonitoringBefore = Get-NatsMonitoringStats
    
    # Make the API call
    $start = Get-Date
    try {
        $response = Invoke-WebRequest -Uri $ProducerUrl -Method POST -TimeoutSec 300
        $end = Get-Date
        $duration = ($end - $start).TotalMilliseconds
        
        # Store duration
        $durations += $duration
        
        Write-Host "Status: $($response.StatusCode)" -ForegroundColor Green
        Write-Host "Time Taken: $([math]::Round($duration, 2)) ms"
        Write-Host "Throughput: $([math]::Round($Count / ($duration / 1000), 2)) messages/sec"
        
        # Wait for consumer to process messages
        Write-Host "Waiting for consumer to process messages..." -ForegroundColor Cyan
        Start-Sleep -Seconds 2
        
        # Get messages AFTER this iteration
        $afterStats = Get-ConsumerStats
        $messagesAfter = if ($afterStats) { $afterStats.totalMessages } else { 0 }
        $messagesThisIteration = $messagesAfter - $messagesBefore
        $lost = $Count - $messagesThisIteration
        $lossPercent = if ($Count -gt 0) { ($lost / $Count) * 100 } else { 0 }
        
        # Store consumer metrics
        $messagesReceived += $messagesThisIteration
        $messagesLost += $lost
        $lossPercentages += $lossPercent
        
        if ($afterStats) {
            $avgLatencies += $afterStats.averageLatencyMs
        }
        
        # Display consumer stats for this iteration
        Write-Host "`n--- Consumer Stats (Iteration $i) ---" -ForegroundColor Cyan
        Write-Host "Messages Sent: $Count"
        Write-Host "Messages Received: $messagesThisIteration" -ForegroundColor $(if ($messagesThisIteration -eq $Count) { "Green" } else { "Red" })
        Write-Host "Messages Lost: $lost" -ForegroundColor $(if ($lost -eq 0) { "Green" } else { "Red" })
        Write-Host "Loss Percentage: $([math]::Round($lossPercent, 2))%" -ForegroundColor $(if ($lossPercent -eq 0) { "Green" } else { "Red" })
        Write-Host "Total Messages (Cumulative): $messagesAfter"
        if ($afterStats) {
            Write-Host "Average Latency: $([math]::Round($afterStats.averageLatencyMs, 2)) ms"
        }
        
        # Capture NATS stats after the call
        $statsAfter = Get-NatsStats
        $natsMonitoringAfter = Get-NatsMonitoringStats
        
        if ($statsAfter) {
            $cpuUsages += $statsAfter.CPU
            $memoryUsages += $statsAfter.Memory
            
            Write-Host "`n--- NATS Docker Container Stats ---" -ForegroundColor Magenta
            Write-Host "Container: $($statsAfter.ContainerId)"
            Write-Host "CPU: $($statsAfter.CPU)%"
            Write-Host "Memory: $($statsAfter.Memory) MB"
            Write-Host "Memory %: $($statsAfter.MemoryPercent)%"
            Write-Host "PIDs: $($statsAfter.PIDs)"
            
            if ($statsBefore) {
                $cpuDelta = $statsAfter.CPU - $statsBefore.CPU
                $memoryDelta = $statsAfter.Memory - $statsBefore.Memory
                $cpuDeltas += $cpuDelta
                $memoryDeltas += $memoryDelta
                Write-Host "CPU Delta: $([math]::Round($cpuDelta, 2))%"
                Write-Host "Memory Delta: $([math]::Round($memoryDelta, 2)) MB"
            }
        }
        
        if ($natsMonitoringAfter) {
            $connectionCounts += $natsMonitoringAfter.Connections
            Write-Host "`n--- NATS Monitoring Stats ---" -ForegroundColor Magenta
            Write-Host "Active Connections: $($natsMonitoringAfter.Connections)"
            Write-Host "Total Connections: $($natsMonitoringAfter.TotalConnections)"
            Write-Host "Subscriptions: $($natsMonitoringAfter.Subscriptions)"
            Write-Host "Slow Consumers: $($natsMonitoringAfter.SlowConsumers)" -ForegroundColor $(if ($natsMonitoringAfter.SlowConsumers -gt 0) { "Red" } else { "Green" })
            Write-Host "In Messages: $($natsMonitoringAfter.InMsgs)"
            Write-Host "Out Messages: $($natsMonitoringAfter.OutMsgs)"
        }
        
    } catch {
        Write-Host "Error on iteration $i : $_" -ForegroundColor Red
        $durations += 0
        $messagesReceived += 0
        $messagesLost += $Count
        $lossPercentages += 100
    }
    
    # Small delay between iterations
    Start-Sleep -Milliseconds 500
}

# ===============================
# Calculate and Display Statistics
# ===============================
Write-Host "`n`n==============================="
Write-Host "BENCHMARK SUMMARY" -ForegroundColor Yellow
Write-Host "==============================="

# Duration Statistics
$avgDuration = ($durations | Measure-Object -Average).Average
$minDuration = ($durations | Measure-Object -Minimum).Minimum
$maxDuration = ($durations | Measure-Object -Maximum).Maximum
$totalDuration = ($durations | Measure-Object -Sum).Sum

Write-Host "`n--- Duration Statistics ---" -ForegroundColor Cyan
Write-Host "  Average: $([math]::Round($avgDuration, 2)) ms"
Write-Host "  Minimum: $([math]::Round($minDuration, 2)) ms"
Write-Host "  Maximum: $([math]::Round($maxDuration, 2)) ms"
Write-Host "  Total: $([math]::Round($totalDuration / 1000, 2)) seconds"

# Throughput Statistics
$avgThroughput = $Count / ($avgDuration / 1000)
Write-Host "`n--- Throughput Statistics ---" -ForegroundColor Cyan
Write-Host "  Average: $([math]::Round($avgThroughput, 2)) messages/sec"
Write-Host "  Total Messages Sent: $($Count * $Iterations)"

# ===============================
# MESSAGE DELIVERY STATISTICS
# ===============================
Write-Host "`n===============================" -ForegroundColor Red
Write-Host "MESSAGE DELIVERY STATISTICS" -ForegroundColor Red
Write-Host "===============================" -ForegroundColor Red

$totalSent = $Count * $Iterations
$totalReceived = ($messagesReceived | Measure-Object -Sum).Sum
$totalLost = ($messagesLost | Measure-Object -Sum).Sum
$overallLossPercent = if ($totalSent -gt 0) { ($totalLost / $totalSent) * 100 } else { 0 }

Write-Host "`n--- Overall Message Delivery ---" -ForegroundColor Cyan
Write-Host "  Total Messages Sent: $totalSent"
Write-Host "  Total Messages Received: $totalReceived" -ForegroundColor $(if ($totalReceived -eq $totalSent) { "Green" } else { "Red" })
Write-Host "  Total Messages Lost: $totalLost" -ForegroundColor $(if ($totalLost -eq 0) { "Green" } else { "Red" })
Write-Host "  Overall Loss Percentage: $([math]::Round($overallLossPercent, 4))%" -ForegroundColor $(if ($overallLossPercent -eq 0) { "Green" } else { "Red" })

if ($lossPercentages.Count -gt 0) {
    $avgLoss = ($lossPercentages | Measure-Object -Average).Average
    $minLoss = ($lossPercentages | Measure-Object -Minimum).Minimum
    $maxLoss = ($lossPercentages | Measure-Object -Maximum).Maximum
    
    Write-Host "`n--- Per-Iteration Loss Statistics ---" -ForegroundColor Cyan
    Write-Host "  Average Loss: $([math]::Round($avgLoss, 4))%"
    Write-Host "  Minimum Loss: $([math]::Round($minLoss, 4))%"
    Write-Host "  Maximum Loss: $([math]::Round($maxLoss, 4))%"
}

if ($avgLatencies.Count -gt 0) {
    $avgLatency = ($avgLatencies | Measure-Object -Average).Average
    $minLatency = ($avgLatencies | Measure-Object -Minimum).Minimum
    $maxLatency = ($avgLatencies | Measure-Object -Maximum).Maximum
    
    Write-Host "`n--- Latency Statistics ---" -ForegroundColor Cyan
    Write-Host "  Average Latency: $([math]::Round($avgLatency, 2)) ms"
    Write-Host "  Minimum Latency: $([math]::Round($minLatency, 2)) ms"
    Write-Host "  Maximum Latency: $([math]::Round($maxLatency, 2)) ms"
}

# CPU Statistics (if available)
if ($cpuUsages.Count -gt 0) {
    $avgCpu = ($cpuUsages | Measure-Object -Average).Average
    $minCpu = ($cpuUsages | Measure-Object -Minimum).Minimum
    $maxCpu = ($cpuUsages | Measure-Object -Maximum).Maximum
    
    Write-Host "`n--- NATS Server CPU Usage Statistics ---" -ForegroundColor Magenta
    Write-Host "  Average: $([math]::Round($avgCpu, 2))%"
    Write-Host "  Minimum: $([math]::Round($minCpu, 2))%"
    Write-Host "  Maximum: $([math]::Round($maxCpu, 2))%"
}

# Memory Statistics (if available)
if ($memoryUsages.Count -gt 0) {
    $avgMemory = ($memoryUsages | Measure-Object -Average).Average
    $minMemory = ($memoryUsages | Measure-Object -Minimum).Minimum
    $maxMemory = ($memoryUsages | Measure-Object -Maximum).Maximum
    
    Write-Host "`n--- NATS Server Memory Usage Statistics ---" -ForegroundColor Magenta
    Write-Host "  Average: $([math]::Round($avgMemory, 2)) MB"
    Write-Host "  Minimum: $([math]::Round($minMemory, 2)) MB"
    Write-Host "  Maximum: $([math]::Round($maxMemory, 2)) MB"
}

# Connection Statistics (if available)
if ($connectionCounts.Count -gt 0) {
    $avgConnections = ($connectionCounts | Measure-Object -Average).Average
    $minConnections = ($connectionCounts | Measure-Object -Minimum).Minimum
    $maxConnections = ($connectionCounts | Measure-Object -Maximum).Maximum
    
    Write-Host "`n--- NATS Connection Statistics ---" -ForegroundColor Magenta
    Write-Host "  Average Connections: $([math]::Round($avgConnections, 2))"
    Write-Host "  Minimum Connections: $minConnections"
    Write-Host "  Maximum Connections: $maxConnections"
}

# CPU Delta Statistics (if available)
if ($cpuDeltas.Count -gt 0) {
    $avgCpuDelta = ($cpuDeltas | Measure-Object -Average).Average
    $minCpuDelta = ($cpuDeltas | Measure-Object -Minimum).Minimum
    $maxCpuDelta = ($cpuDeltas | Measure-Object -Maximum).Maximum
    
    Write-Host "`n--- NATS CPU Delta (Before/After) Statistics ---" -ForegroundColor Magenta
    Write-Host "  Average Change: $([math]::Round($avgCpuDelta, 2))%"
    Write-Host "  Minimum Change: $([math]::Round($minCpuDelta, 2))%"
    Write-Host "  Maximum Change: $([math]::Round($maxCpuDelta, 2))%"
}

# Memory Delta Statistics (if available)
if ($memoryDeltas.Count -gt 0) {
    $avgMemoryDelta = ($memoryDeltas | Measure-Object -Average).Average
    $minMemoryDelta = ($memoryDeltas | Measure-Object -Minimum).Minimum
    $maxMemoryDelta = ($memoryDeltas | Measure-Object -Maximum).Maximum
    
    Write-Host "`n--- NATS Memory Delta (Before/After) Statistics ---" -ForegroundColor Magenta
    Write-Host "  Average Change: $([math]::Round($avgMemoryDelta, 2)) MB"
    Write-Host "  Minimum Change: $([math]::Round($minMemoryDelta, 2)) MB"
    Write-Host "  Maximum Change: $([math]::Round($maxMemoryDelta, 2)) MB"
}

# ===============================
# Per-Iteration Summary Table
# ===============================
Write-Host "`n==============================="
Write-Host "PER-ITERATION SUMMARY TABLE" -ForegroundColor Yellow
Write-Host "==============================="
Write-Host ("{0,-10} {1,-15} {2,-15} {3,-12} {4,-12} {5,-12}" -f "Iteration", "Duration(ms)", "Throughput", "Received", "Lost", "Loss%")
Write-Host ("-" * 80)

for ($j = 0; $j -lt $Iterations; $j++) {
    $iterDuration = if ($j -lt $durations.Count) { [math]::Round($durations[$j], 2) } else { "N/A" }
    $iterThroughput = if ($j -lt $durations.Count -and $durations[$j] -gt 0) { [math]::Round($Count / ($durations[$j] / 1000), 0) } else { "N/A" }
    $iterReceived = if ($j -lt $messagesReceived.Count) { $messagesReceived[$j] } else { "N/A" }
    $iterLost = if ($j -lt $messagesLost.Count) { $messagesLost[$j] } else { "N/A" }
    $iterLossPercent = if ($j -lt $lossPercentages.Count) { [math]::Round($lossPercentages[$j], 2) } else { "N/A" }
    
    $lossColor = if ($iterLost -eq 0) { "Green" } else { "Red" }
    Write-Host ("{0,-10} {1,-15} {2,-15} {3,-12} {4,-12} {5,-12}" -f ($j + 1), $iterDuration, $iterThroughput, $iterReceived, $iterLost, "$iterLossPercent%")
}

# ===============================
# Final Consumer Statistics
# ===============================
Write-Host "`n==============================="
Write-Host "FINAL CONSUMER STATISTICS" -ForegroundColor Yellow
Write-Host "==============================="

try {
    $finalConsumerStats = Get-ConsumerStats
    if ($finalConsumerStats) {
        Write-Host "Total Messages Received: $($finalConsumerStats.totalMessages)"
        Write-Host "Average Latency: $([math]::Round($finalConsumerStats.averageLatencyMs, 2)) ms"
        Write-Host "Messages Per Second: $([math]::Round($finalConsumerStats.messagesPerSecond, 2))"
        Write-Host "Last Minute: $($finalConsumerStats.lastMinute)"
        Write-Host "Last 5 Minutes: $($finalConsumerStats.last5Minutes)"
    }
} catch {
    Write-Host "Could not retrieve final consumer statistics: $_" -ForegroundColor Red
}

Write-Host "`n==============================="
Write-Host "Benchmark Complete!" -ForegroundColor Green
Write-Host "==============================="
