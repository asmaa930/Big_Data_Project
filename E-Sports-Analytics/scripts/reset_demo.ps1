# ==========================================
# E-Sports Analytics - Portable Demo Reset
# ==========================================

$ErrorActionPreference = "Stop"

$Stage = "Initialization"
$OffsetFile = $null

try {

    # --------------------------------------
    # 1. Detect project paths automatically
    # --------------------------------------

    $ProjectRoot = Split-Path -Parent $PSScriptRoot
    $BigDataRoot = Split-Path -Parent $ProjectRoot

    $ToolsRoot = Join-Path $BigDataRoot "tools"
    $DataRoot = Join-Path $BigDataRoot "data"

    $KafkaRoot = Join-Path $ToolsRoot "Kafka"
    $Psql = Join-Path $ToolsRoot "PostgreSQL\bin\psql.exe"
    $JavaExe = Join-Path $ToolsRoot "Java_jdk-25.0.5.1\bin\java.exe"

    $ConfigFile = Join-Path $ProjectRoot "config\database.properties"

    $CheckpointPath = Join-Path $DataRoot "checkpoints\esports-stream"
    $FailedPath = Join-Path $DataRoot "output\nifi-failed"

    $KafkaServer = "localhost:9092"
    $ConsumerGroup = "nifi-esports-consumer"

    $RawTopic = "esports-events"
    $CleanTopic = "esports-events-cleaned"

    Write-Host "`n=== E-Sports Analytics Demo Reset ===" -ForegroundColor Cyan

    # --------------------------------------
    # 2. Validate required paths
    # --------------------------------------

    $Stage = "Validating required paths"

    $requiredPaths = @(
        $ConfigFile,
        $Psql,
        $JavaExe,
        "$KafkaRoot\libs",
        "$KafkaRoot\config"
    )

    foreach ($path in $requiredPaths) {
        if (!(Test-Path -LiteralPath $path)) {
            throw "Required path not found: $path"
        }
    }

    # Java supports classpath wildcards. This avoids expanding all JAR
    # paths into a very long Windows command line.
    $KafkaClasspath = Join-Path $KafkaRoot "libs\*"

    $KafkaLogConfig = Join-Path $KafkaRoot "config\tools-log4j2.yaml"

    if (!(Test-Path -LiteralPath $KafkaLogConfig)) {
        $KafkaLogConfig = Join-Path $KafkaRoot "config\log4j2.yaml"
    }

    if (!(Test-Path -LiteralPath $KafkaLogConfig)) {
        throw "Kafka Log4j configuration file was not found."
    }

    # --------------------------------------
    # 3. Check Spark and Producer processes
    # --------------------------------------

    $Stage = "Checking running processes"

    $activeProcesses = Get-CimInstance Win32_Process |
        Where-Object {
            $_.Name -match '^(java|python|pythonw)\.exe$' -and (
                $_.CommandLine -match '(?i)org\.apache\.spark|spark-submit|pyspark|streaming\.py' -or
                (
                    $_.Name -match '^python' -and
                    $_.CommandLine -match '(?i)producer\.py'
                )
            )
        }

    if ($activeProcesses) {
        $activeProcesses |
            Select-Object ProcessId, Name |
            Format-Table -AutoSize

        throw "Stop Spark and the Python Producer before resetting."
    }

    Write-Host "Spark and Producer are not running." -ForegroundColor Green
    Write-Host "Make sure all NiFi processors are stopped before continuing." -ForegroundColor Yellow

    # NOTE:
    # NiFi processor confirmation remains MANUAL.
    # Do not add NiFi REST API verification or credential reset here.

    $nifiConfirmation = Read-Host "Type STOPPED after confirming all NiFi processors are stopped"

    if ($nifiConfirmation -cne "STOPPED") {
        throw "NiFi stop confirmation not provided. Reset cancelled."
    }

    # NiFi queues are checked and emptied manually in the UI.
    # Do not use the NiFi REST API or delete repository files here.
    $queueConfirmation = Read-Host "Type QUEUES-EMPTY after confirming ALL NiFi connections have 0 queued FlowFiles"

    if ($queueConfirmation -cne "QUEUES-EMPTY") {
        throw "NiFi queue confirmation not provided. Reset cancelled."
    }

    # --------------------------------------
    # 4. Verify Kafka broker is running
    # --------------------------------------

    $Stage = "Checking Kafka broker"

    $kafkaPortOpen = Test-NetConnection `
        -ComputerName "localhost" `
        -Port 9092 `
        -InformationLevel Quiet

    if (!$kafkaPortOpen) {
        throw "Kafka broker is not reachable at localhost:9092. Start Kafka before running the reset."
    }

    Write-Host "Kafka broker is reachable at localhost:9092." -ForegroundColor Green

    # --------------------------------------
    # 5. Kafka command helper (direct Java)
    # --------------------------------------

    $Stage = "Preparing Kafka command helper"

    function Invoke-Kafka {
        param(
            [Parameter(Mandatory = $true)]
            [string]$Tool,

            [Parameter(Mandatory = $true)]
            [string[]]$Arguments
        )

        $className = switch ($Tool) {
            "kafka-consumer-groups" {
                "org.apache.kafka.tools.consumer.group.ConsumerGroupCommand"
            }
            "kafka-get-offsets" {
                "org.apache.kafka.tools.GetOffsetShell"
            }
            "kafka-delete-records" {
                "org.apache.kafka.tools.DeleteRecordsCommand"
            }
            default {
                throw "Unsupported Kafka tool: $Tool"
            }
        }

        
        $previousErrorActionPreference = $ErrorActionPreference

        try {
            $ErrorActionPreference = "Continue"

            $result = & $script:JavaExe `
                "-Dlog4j2.configurationFile=$script:KafkaLogConfig" `
                "-Dkafka.logs.dir=$script:KafkaRoot\logs" `
                -cp $script:KafkaClasspath `
                $className `
                @Arguments 2>&1

            $exitCode = $LASTEXITCODE
        }
        finally {
            $ErrorActionPreference = $previousErrorActionPreference
        }

        if ($exitCode -ne 0) {
            $result | ForEach-Object { Write-Host $_ }
            throw "Kafka command failed: $Tool (exit code: $exitCode)"
        }

        return $result

    }

    # Expose helper variables to the function scope.
    $script:JavaExe = $JavaExe
    $script:KafkaClasspath = $KafkaClasspath
    $script:KafkaLogConfig = $KafkaLogConfig
    $script:KafkaRoot = $KafkaRoot

    # --------------------------------------
    # 6. Load database configuration
    # --------------------------------------

    $Stage = "Reading database configuration"

    $config = @{}

    Get-Content -LiteralPath $ConfigFile | ForEach-Object {
        if ($_ -match '^\s*([^#\s][^=]*)=(.*)$') {
            $config[$matches[1].Trim()] = $matches[2].Trim()
        }
    }

    $requiredKeys = @(
        "DB_HOST",
        "DB_PORT",
        "DB_NAME",
        "DB_USER",
        "DB_PASSWORD"
    )

    foreach ($key in $requiredKeys) {
        if (!$config[$key]) {
            throw "Missing database setting: $key"
        }
    }

    # --------------------------------------
    # 7. Check NiFi Consumer Group
    # --------------------------------------

    $Stage = "Checking NiFi Consumer Group"

    $groupInfo = Invoke-Kafka "kafka-consumer-groups" @(
        "--bootstrap-server", $KafkaServer,
        "--describe",
        "--group", $ConsumerGroup,
        "--state"
    )

    $groupText = $groupInfo -join "`n"

    if ($groupText -match '(?i)does not exist') {
        Write-Host "NiFi Consumer Group does not exist; no active members." -ForegroundColor Green
    }
    else {
        $memberMatches = [regex]::Matches(
            $groupText,
            '(?m)^\s*\S.*\s(\d+)\s*$'
        )

        if ($memberMatches.Count -eq 0) {
            $groupInfo | ForEach-Object { Write-Host $_ }
            throw "Could not determine whether the NiFi Consumer Group has active members."
        }

        $memberCounts = @(
            foreach ($match in $memberMatches) {
                [int]$match.Groups[1].Value
            }
        )

        if (@($memberCounts | Where-Object { $_ -gt 0 }).Count -gt 0) {
            $groupInfo | ForEach-Object { Write-Host $_ }
            throw "NiFi Consumer Group still has active members."
        }

        Write-Host "NiFi Consumer Group has no active members." -ForegroundColor Green
    }

    # --------------------------------------
    # 8. Read current Kafka offsets
    # --------------------------------------

    $Stage = "Reading Kafka offsets"

    $offsetEntries = @()

    foreach ($topic in @($RawTopic, $CleanTopic)) {

        $offsetOutput = Invoke-Kafka "kafka-get-offsets" @(
            "--bootstrap-server", $KafkaServer,
            "--topic", $topic,
            "--time", "-1"
        )

        $topicEntries = @()

        foreach ($line in $offsetOutput) {
            if ("$line" -match "^$([regex]::Escape($topic)):(\d+):(\d+)$") {
                $topicEntries += @{
                    topic = $topic
                    partition = [int]$matches[1]
                    offset = [long]$matches[2]
                }
            }
        }

        if ($topicEntries.Count -eq 0) {
            $offsetOutput | ForEach-Object { Write-Host $_ }
            throw "Could not read offsets for topic: $topic"
        }

        $offsetEntries += $topicEntries
    }

    # Verify expected partition layout.
    $rawPartitions = @(
        $offsetEntries |
            Where-Object { $_.topic -eq $RawTopic } |
            ForEach-Object { $_.partition } |
            Sort-Object
    )

    $cleanPartitions = @(
        $offsetEntries |
            Where-Object { $_.topic -eq $CleanTopic } |
            ForEach-Object { $_.partition } |
            Sort-Object
    )

    if (($rawPartitions -join ",") -ne "0,1,2") {
        throw "Unexpected partition layout for $RawTopic. Found: $($rawPartitions -join ',')"
    }

    if (($cleanPartitions -join ",") -ne "0") {
        throw "Unexpected partition layout for $CleanTopic. Found: $($cleanPartitions -join ',')"
    }

    # --------------------------------------
    # 9. Check PostgreSQL connection/tables
    # --------------------------------------

    $Stage = "Checking PostgreSQL"

    $env:PGPASSWORD = $config["DB_PASSWORD"]

    try {

        $tableCount = & $Psql `
            -h $config["DB_HOST"] `
            -p $config["DB_PORT"] `
            -U $config["DB_USER"] `
            -d $config["DB_NAME"] `
            -t `
            -A `
            -v ON_ERROR_STOP=1 `
            -c "SELECT COUNT(*) FROM pg_tables WHERE schemaname = 'public' AND tablename IN ('match_analytics', 'team_analytics', 'team_minute_analytics', 'player_minute_analytics', 'zone_team_analytics', 'objective_timeline', 'streaming_batches');"

        if ($LASTEXITCODE -ne 0) {
            throw "Could not connect to PostgreSQL."
        }

        if ("$tableCount".Trim() -ne "7") {
            throw "One or more required PostgreSQL tables are missing."
        }
    }
    finally {
        Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
    }

    Write-Host "PostgreSQL connection and required tables verified." -ForegroundColor Green

    # --------------------------------------
    # 10. Show reset plan
    # --------------------------------------

    Write-Host "`nKafka records to be cleared:" -ForegroundColor Yellow

    $offsetEntries |
        Select-Object topic, partition, offset |
        Format-Table -AutoSize

    Write-Host "PostgreSQL tables:"
    Write-Host "  match_analytics"
    Write-Host "  team_analytics"
    Write-Host "  team_minute_analytics"
    Write-Host "  player_minute_analytics"
    Write-Host "  zone_team_analytics"
    Write-Host "  objective_timeline"
    Write-Host "  streaming_batches"

    Write-Host "`nNiFi queues: manually confirmed empty"
    Write-Host "Checkpoint: $CheckpointPath"
    Write-Host "Failed events folder: $FailedPath"

    Write-Host "`nWARNING: Previous demo data will be permanently deleted." -ForegroundColor Red

    $confirmation = Read-Host "Type RESET to continue"

    if ($confirmation -cne "RESET") {
        Write-Host "`nReset cancelled. No data was changed." -ForegroundColor Yellow
        return
    }

    # --------------------------------------
    # 11. Delete Kafka records
    # --------------------------------------

    $Stage = "Deleting Kafka records"

    Write-Host "`n[1/5] Clearing Kafka records..." -ForegroundColor Cyan

    $OffsetFile = Join-Path $env:TEMP "esports-reset-offsets-$([guid]::NewGuid()).json"

    $offsetJson = @{
        partitions = @($offsetEntries)
        version = 1
    } | ConvertTo-Json -Depth 5

    [System.IO.File]::WriteAllText(
        $OffsetFile,
        $offsetJson,
        [System.Text.UTF8Encoding]::new($false)
    )

    Invoke-Kafka "kafka-delete-records" @(
        "--bootstrap-server", $KafkaServer,
        "--offset-json-file", $OffsetFile
    ) | ForEach-Object { Write-Host $_ }

    Remove-Item $OffsetFile -Force -ErrorAction SilentlyContinue
    $OffsetFile = $null

    # --------------------------------------
    # 12. Reset NiFi Consumer Group offsets
    # --------------------------------------

    $Stage = "Resetting NiFi Consumer Group offsets"

    Write-Host "`n[2/5] Resetting NiFi Consumer Group..." -ForegroundColor Cyan

    Invoke-Kafka "kafka-consumer-groups" @(
        "--bootstrap-server", $KafkaServer,
        "--group", $ConsumerGroup,
        "--topic", $RawTopic,
        "--reset-offsets",
        "--to-earliest",
        "--execute"
    ) | ForEach-Object { Write-Host $_ }

    # --------------------------------------
    # 13. Clear PostgreSQL tables
    # --------------------------------------

    $Stage = "Clearing PostgreSQL tables"

    Write-Host "`n[3/5] Clearing PostgreSQL tables..." -ForegroundColor Cyan

    $env:PGPASSWORD = $config["DB_PASSWORD"]

    try {

        & $Psql `
            -h $config["DB_HOST"] `
            -p $config["DB_PORT"] `
            -U $config["DB_USER"] `
            -d $config["DB_NAME"] `
            -v ON_ERROR_STOP=1 `
            -c "TRUNCATE TABLE match_analytics, team_analytics, team_minute_analytics, player_minute_analytics, zone_team_analytics, objective_timeline, streaming_batches;"

        if ($LASTEXITCODE -ne 0) {
            throw "PostgreSQL reset failed."
        }
    }
    finally {
        Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue
    }

    # --------------------------------------
    # 14. Clear Spark Checkpoint
    # --------------------------------------

    $Stage = "Clearing Spark Checkpoint"

    Write-Host "`n[4/5] Clearing Spark Checkpoint..." -ForegroundColor Cyan

    if (Test-Path -LiteralPath $CheckpointPath) {
        Remove-Item -LiteralPath $CheckpointPath -Recurse -Force
    }

    # --------------------------------------
    # 15. Clear NiFi failed files
    # --------------------------------------

    $Stage = "Clearing NiFi failed files"

    Write-Host "`n[5/5] Clearing NiFi failure output folder..." -ForegroundColor Cyan

    if (Test-Path -LiteralPath $FailedPath) {
        Get-ChildItem -LiteralPath $FailedPath -Force |
            Remove-Item -Recurse -Force
    }

    Write-Host "`nDemo reset completed successfully!" -ForegroundColor Green
}
catch {

    Write-Host "`nRESET FAILED during: $Stage" -ForegroundColor Red
    Write-Host $_ -ForegroundColor Red

    Write-Host "Some steps may already have completed. Check the components before retrying." -ForegroundColor Yellow
}
finally {

    # Remove temporary offset JSON file, if it still exists.
    if ($OffsetFile -and (Test-Path -LiteralPath $OffsetFile)) {
        Remove-Item -LiteralPath $OffsetFile -Force -ErrorAction SilentlyContinue
    }

    # Remove database password from environment.
    Remove-Item Env:PGPASSWORD -ErrorAction SilentlyContinue

    # Clear helper variables from this PowerShell session.
    Remove-Variable JavaExe, KafkaClasspath, KafkaLogConfig, KafkaRoot -Scope Script -ErrorAction SilentlyContinue
}
