<#
.SYNOPSIS
    Create KQL tables and ingest data for the Solar Farm domain.
.DESCRIPTION
    Creates the raw stream, curated RTI tables, and 6 KQL tables for solar plant telemetry:
      - ArrayReading      (enriched from SensorTelemetry.csv with array/plant context)
      - ArrayTelemetry    (wide-format ontology timeseries table)
      - ArrayAlert        (alerts with array/component context)
      - EnergyMetric      (energy production per array over time)
      - WeatherMetric     (weather station readings: irradiance, temp, wind)
      - MaintenanceMetric (maintenance event tracking with cost and duration)
#>
param(
    [Parameter(Mandatory=$true)]  [string]$WorkspaceId,
    [Parameter(Mandatory=$false)] [string]$EventhouseId,
    [Parameter(Mandatory=$false)] [string]$KqlDatabaseId,
    [Parameter(Mandatory=$false)] [string]$QueryServiceUri,
    [Parameter(Mandatory=$false)] [string]$KqlDatabaseName,
    [Parameter(Mandatory=$false)] [string]$DataFolder,
    [ValidateRange(0, 72)][int]$DemoHistoryHours = 0,
    [ValidateRange(5, 60)][int]$DemoStepMinutes = 15,
    [string]$DemoRunId,
    [switch]$SkipSeed,
    [switch]$EnableAppBridge
)

$ErrorActionPreference = "Stop"
if (-not $DataFolder) { $DataFolder = Join-Path $PSScriptRoot "data" }

Write-Host "=== Deploying Solar Farm KQL Tables ===" -ForegroundColor Cyan

$fabricToken = (Get-AzAccessToken -ResourceUrl "https://api.fabric.microsoft.com").Token
$fabricHeaders = @{ "Authorization" = "Bearer $fabricToken"; "Content-Type" = "application/json" }
$apiBase = "https://api.fabric.microsoft.com/v1"

if (-not $EventhouseId -or -not $KqlDatabaseId -or -not $QueryServiceUri) {
    $allItems = (Invoke-RestMethod -Uri "$apiBase/workspaces/$WorkspaceId/items" -Headers $fabricHeaders).value
    if (-not $KqlDatabaseId) {
        $kqlDbs = $allItems | Where-Object { $_.type -eq 'KQLDatabase' }
        if ($KqlDatabaseName) { $kqlDb = $kqlDbs | Where-Object { $_.displayName -eq $KqlDatabaseName } | Select-Object -First 1 }
        if (-not $kqlDb) { $kqlDb = $kqlDbs | Select-Object -First 1 }
        if ($kqlDb) { $KqlDatabaseId = $kqlDb.id } else { exit 1 }
    }
    if (-not $EventhouseId) {
        $ehs = $allItems | Where-Object { $_.type -eq 'Eventhouse' }
        if ($KqlDatabaseName) { $eh = $ehs | Where-Object { $_.displayName -eq $KqlDatabaseName } | Select-Object -First 1 }
        if (-not $eh) { $eh = $ehs | Select-Object -First 1 }
        if ($eh) { $EventhouseId = $eh.id }
    }
    if (-not $QueryServiceUri -and $EventhouseId) { $ehD = Invoke-RestMethod -Uri "$apiBase/workspaces/$WorkspaceId/eventhouses/$EventhouseId" -Headers $fabricHeaders; $QueryServiceUri = $ehD.properties.queryServiceUri }
}
if (-not $QueryServiceUri) { exit 1 }
if (-not $KqlDatabaseName) { $kqlDbDetails = Invoke-RestMethod -Uri "$apiBase/workspaces/$WorkspaceId/kqlDatabases/$KqlDatabaseId" -Headers $fabricHeaders; $KqlDatabaseName = $kqlDbDetails.displayName }

$kustoToken = $null
foreach ($resource in @($QueryServiceUri, "https://kusto.kusto.windows.net", "https://api.fabric.microsoft.com")) {
    try { $kustoToken = (Get-AzAccessToken -ResourceUrl $resource).Token; break } catch {}
}
if (-not $kustoToken) { exit 1 }

function Invoke-KustoMgmt {
    param([string]$Command, [string]$Description)
    if ($Description) { Write-Host "  $Description" -ForegroundColor Gray }
    $body = @{ db = $KqlDatabaseName; csl = $Command } | ConvertTo-Json -Depth 2
    $h = @{ "Authorization" = "Bearer $kustoToken"; "Content-Type" = "application/json; charset=utf-8" }
    for ($a = 1; $a -le 3; $a++) {
        try { return Invoke-RestMethod -Method Post -Uri "$QueryServiceUri/v1/rest/mgmt" -Headers $h -Body ([System.Text.Encoding]::UTF8.GetBytes($body)) -ContentType "application/json; charset=utf-8" }
        catch {
            if ($Command -match '^\s*\.(ingest|append|set-or-append)\b') { throw }
            $statusCode = if ($_.Exception.Response) { [int]$_.Exception.Response.StatusCode } else { 0 }
            $retryable = $statusCode -eq 0 -or $statusCode -in @(408, 429) -or $statusCode -ge 500
            if ($a -lt 3 -and $retryable) { Start-Sleep -Seconds (10 * $a) } else { throw }
        }
    }
}

function Get-KustoTableCount {
    param([Parameter(Mandatory = $true)][string]$TableName)
    $body = @{ db = $KqlDatabaseName; csl = "$TableName | count" } | ConvertTo-Json -Depth 3
    $h = @{ "Authorization" = "Bearer $kustoToken"; "Content-Type" = "application/json; charset=utf-8" }
    $result = Invoke-RestMethod -Method Post -Uri "$QueryServiceUri/v1/rest/query" -Headers $h -Body ([System.Text.Encoding]::UTF8.GetBytes($body)) -ContentType "application/json; charset=utf-8"
    if (-not $result.Tables -or -not $result.Tables[0].Rows.Count) { return 0L }
    return [long]$result.Tables[0].Rows[0][0]
}

for ($w = 1; $w -le 6; $w++) { try { Invoke-KustoMgmt -Command ".show database" | Out-Null; break } catch { Start-Sleep -Seconds 15 } }

# -- CREATE TABLES --------------------------------------------------------
Write-Host "`n[Step 1] Creating KQL tables..." -ForegroundColor Cyan

$tables = @(
    @{ Name = "SolarTelemetryRaw"; Schema = "(Timestamp:datetime, ArrayId:string, PlantId:string, SensorId:string, SensorType:string, Value:real, Unit:string, Quality:string, IsAnomaly:bool, EventKind:string, EventId:string, AlertType:string, Severity:string, MetricValue:real, ThresholdValue:real, Component:string, Message:string, IsAcknowledged:bool, EventType:string, Priority:string, DurationHours:real, CostUSD:real, Status:string, StationId:string, IrradianceWm2:real, AmbientTempC:real, WindSpeedMs:real, HumidityPct:real, PressureHPa:real, CloudCoverPct:real, RainMm:real, PowerOutputKW:real, PerformanceRatio:real, ModuleTempC:real, InverterEfficiency:real, GridFrequencyHz:real, Latitude:real, Longitude:real, PlantName:string, Region:string, CapacityMWc:real, TechnicianId:string, Source:string, DemoRunId:string)" },
    @{ Name = "ArrayReading"; Schema = "(ArrayId:string, PlantId:string, SensorId:string, SensorType:string, Timestamp:datetime, Value:real, Unit:string, Quality:string, IsAnomaly:bool)" },
    @{ Name = "ArrayTelemetry"; Schema = "(ArrayId:string, Timestamp:datetime, IrradianceWm2:real, PowerOutputKW:real, ModuleTempC:real, InverterLoadPct:real, VoltageV:real, CurrentA:real)" },
    @{ Name = "ArrayAlert"; Schema = "(AlertId:string, ArrayId:string, PlantId:string, Timestamp:datetime, AlertType:string, Severity:string, MetricValue:real, ThresholdValue:real, Component:string, Message:string, IsAcknowledged:bool)" },
    @{ Name = "PlantLocation"; Schema = "(PlantId:string, PlantName:string, Region:string, Latitude:real, Longitude:real, CapacityMWc:real, LastUpdated:datetime)" },
    @{ Name = "EnergyMetric"; Schema = "(ArrayId:string, PlantId:string, Timestamp:datetime, IrradianceWm2:real, PowerOutputKW:real, PerformanceRatio:real, ModuleTempC:real, InverterEfficiency:real, GridFrequencyHz:real)" },
    @{ Name = "WeatherMetric"; Schema = "(StationId:string, PlantId:string, Timestamp:datetime, IrradianceWm2:real, AmbientTempC:real, WindSpeedMs:real, HumidityPct:real, PressureHPa:real, CloudCoverPct:real, RainMm:real)" },
    @{ Name = "MaintenanceMetric"; Schema = "(EventId:string, ArrayId:string, PlantId:string, Timestamp:datetime, EventType:string, Component:string, DurationHours:real, CostUSD:real, TechnicianId:string, Status:string)" }
)

foreach ($t in $tables) {
    try { Invoke-KustoMgmt -Command ".create-merge table $($t.Name) $($t.Schema)" -Description "Creating $($t.Name)..." | Out-Null; Write-Host "  [OK] $($t.Name)" -ForegroundColor Green }
    catch { throw "Cannot prepare $($t.Name): $($_.Exception.Message)" }
}
$rawMapping = @($tables[0].Schema.Trim('(', ')').Split(',') | ForEach-Object {
    $column = $_.Trim().Split(':')
    @{ Column = $column[0]; DataType = $column[1]; Properties = @{ Path = '$.' + $column[0] } }
}) | ConvertTo-Json -Depth 5 -Compress
Invoke-KustoMgmt -Command ".create-or-alter table SolarTelemetryRaw ingestion json mapping 'SolarRawJsonMapping' '$rawMapping'" | Out-Null

# -- Enable streaming ingestion policies -----------------------------------
Write-Host "`n[Step 1b] Enabling streaming ingestion policies..." -ForegroundColor Cyan
Invoke-KustoMgmt -Command ".alter table SolarTelemetryRaw policy streamingingestion '{`"IsEnabled`": true}'" -Description "Streaming on SolarTelemetryRaw..." | Out-Null
Write-Host "  [OK] SolarTelemetryRaw streaming enabled" -ForegroundColor Green

# Update policies keep the app stream, RTI reading table, and ontology time-series table in sync.
Write-Host "`n[Step 1c] Configuring RTI update policies and table lifecycle..." -ForegroundColor Cyan
$readingTransform = @'
.create-or-alter function with (folder = "SolarFarm/Transforms") SolarTelemetryReadingTransform() {
    SolarTelemetryRaw
    | where EventKind in ("", "Telemetry") and isnotempty(SensorType) and isnotnull(Value)
    | project ArrayId, PlantId, SensorId, SensorType, Timestamp, Value, Unit, Quality, IsAnomaly
}
'@
$arrayTelemetryTransform = @'
.create-or-alter function with (folder = "SolarFarm/Transforms") SolarTelemetryArrayTransform() {
    SolarTelemetryRaw
    | where EventKind in ("", "Telemetry") and isnotempty(SensorType) and isnotnull(Value)
    | project ArrayId, Timestamp,
        IrradianceWm2 = iff(SensorType == "Irradiance", Value, real(null)),
        PowerOutputKW = iff(SensorType == "AcPower", Value, real(null)),
        ModuleTempC = iff(SensorType == "ModuleTemp", Value, real(null)),
        InverterLoadPct = iff(SensorType == "InverterLoad", Value, real(null)),
        VoltageV = real(null), CurrentA = real(null)
}
'@
Invoke-KustoMgmt -Command $readingTransform -Description "Creating SolarTelemetryReadingTransform..." | Out-Null
Invoke-KustoMgmt -Command $arrayTelemetryTransform -Description "Creating SolarTelemetryArrayTransform..." | Out-Null

$readingPolicy = '[{"IsEnabled":true,"Source":"SolarTelemetryRaw","Query":"SolarTelemetryReadingTransform()","IsTransactional":false,"PropagateIngestionProperties":false}]'
$arrayPolicy = '[{"IsEnabled":true,"Source":"SolarTelemetryRaw","Query":"SolarTelemetryArrayTransform()","IsTransactional":false,"PropagateIngestionProperties":false}]'
Invoke-KustoMgmt -Command ".alter table ArrayReading policy update @'$readingPolicy'" -Description "Attaching ArrayReading update policy..." | Out-Null
Invoke-KustoMgmt -Command ".alter table ArrayTelemetry policy update @'$arrayPolicy'" -Description "Attaching ArrayTelemetry update policy..." | Out-Null

$eventTransforms = @(
    @{ Function = 'SolarTelemetryAlertTransform'; Table = 'ArrayAlert'; Query = 'SolarTelemetryAlertTransform()'; Body = @'
.create-or-alter function with (folder = "SolarFarm/Transforms") SolarTelemetryAlertTransform() {
    SolarTelemetryRaw | where EventKind == "Alert"
    | project AlertId = EventId, ArrayId, PlantId, Timestamp, AlertType, Severity, MetricValue, ThresholdValue, Component, Message, IsAcknowledged
}
'@ },
    @{ Function = 'SolarTelemetryEnergyTransform'; Table = 'EnergyMetric'; Query = 'SolarTelemetryEnergyTransform()'; Body = @'
.create-or-alter function with (folder = "SolarFarm/Transforms") SolarTelemetryEnergyTransform() {
    SolarTelemetryRaw | where EventKind == "EnergyMetric"
    | project ArrayId, PlantId, Timestamp, IrradianceWm2, PowerOutputKW, PerformanceRatio, ModuleTempC, InverterEfficiency, GridFrequencyHz
}
'@ },
    @{ Function = 'SolarTelemetryWeatherTransform'; Table = 'WeatherMetric'; Query = 'SolarTelemetryWeatherTransform()'; Body = @'
.create-or-alter function with (folder = "SolarFarm/Transforms") SolarTelemetryWeatherTransform() {
    SolarTelemetryRaw | where EventKind == "WeatherMetric"
    | project StationId, PlantId, Timestamp, IrradianceWm2, AmbientTempC, WindSpeedMs, HumidityPct, PressureHPa, CloudCoverPct, RainMm
}
'@ },
    @{ Function = 'SolarTelemetryMaintenanceTransform'; Table = 'MaintenanceMetric'; Query = 'SolarTelemetryMaintenanceTransform()'; Body = @'
.create-or-alter function with (folder = "SolarFarm/Transforms") SolarTelemetryMaintenanceTransform() {
    SolarTelemetryRaw | where EventKind == "MaintenanceMetric"
    | project EventId, ArrayId, PlantId, Timestamp, EventType, Component, DurationHours, CostUSD, TechnicianId, Status
}
'@ },
    @{ Function = 'SolarTelemetryPlantLocationTransform'; Table = 'PlantLocation'; Query = 'SolarTelemetryPlantLocationTransform()'; Body = @'
.create-or-alter function with (folder = "SolarFarm/Transforms") SolarTelemetryPlantLocationTransform() {
    SolarTelemetryRaw | where EventKind == "PlantLocation"
    | where isnotempty(PlantId) and Latitude between (-90.0 .. 90.0) and Longitude between (-180.0 .. 180.0)
    | project PlantId, PlantName, Region, Latitude, Longitude, CapacityMWc, LastUpdated = Timestamp
}
'@ }
)
foreach ($transform in $eventTransforms) {
    Invoke-KustoMgmt -Command $transform.Body -Description "Creating $($transform.Function)..." | Out-Null
    $policy = "[{`"IsEnabled`":true,`"Source`":`"SolarTelemetryRaw`",`"Query`":`"$($transform.Query)`",`"IsTransactional`":false,`"PropagateIngestionProperties`":false}]"
    Invoke-KustoMgmt -Command ".alter table $($transform.Table) policy update @'$policy'" -Description "Attaching $($transform.Table) update policy..." | Out-Null
}

$rawRetention = '{"SoftDeletePeriod":"3.00:00:00","Recoverability":"Enabled"}'
Invoke-KustoMgmt -Command ".alter table SolarTelemetryRaw policy retention '$rawRetention'" -Description "Setting raw-stream retention to 3 days..." | Out-Null
Invoke-KustoMgmt -Command ".alter table SolarTelemetryRaw policy caching hot = 1d" -Description "Setting raw-stream hot cache..." | Out-Null
foreach ($tableName in @("ArrayReading", "ArrayTelemetry", "ArrayAlert", "PlantLocation", "EnergyMetric", "WeatherMetric", "MaintenanceMetric")) {
    $curatedRetention = '{"SoftDeletePeriod":"30.00:00:00","Recoverability":"Enabled"}'
    Invoke-KustoMgmt -Command ".alter table $tableName policy retention '$curatedRetention'" -Description "Setting $tableName retention to 30 days..." | Out-Null
    Invoke-KustoMgmt -Command ".alter table $tableName policy caching hot = 7d" -Description "Setting $tableName hot cache..." | Out-Null
}

Invoke-KustoMgmt -Command '.create ifnotexists materialized-view with (backfill=true) SolarPlantLocationsLatest on table PlantLocation { PlantLocation | summarize arg_max(LastUpdated, *) by PlantId }' | Out-Null
Invoke-KustoMgmt -Command '.create ifnotexists materialized-view with (backfill=true) SolarArrayEnergyLatest on table EnergyMetric { EnergyMetric | summarize arg_max(Timestamp, *) by ArrayId }' | Out-Null
if ($EnableAppBridge) {
    Invoke-KustoMgmt -Command '.create-merge table SolarAppTelemetry (Timestamp:string, ArrayId:string, SensorId:string, SensorType:string, Value:real, Unit:string, Quality:string)' | Out-Null
    $appTransform = @'
.create-or-alter function with (folder = "SolarFarm/Transforms") SolarAppTelemetryTransform() {
    ArrayReading
    | project Timestamp = strcat(format_datetime(Timestamp, "yyyy-MM-dd"), "T", format_datetime(Timestamp, "HH:mm:ss.fffffff"), "Z"), ArrayId, SensorId, SensorType, Value, Unit, Quality
}
'@
    Invoke-KustoMgmt -Command $appTransform | Out-Null
    Invoke-KustoMgmt -Command '.alter table SolarAppTelemetry policy update @''[{"IsEnabled":true,"Source":"ArrayReading","Query":"SolarAppTelemetryTransform()","IsTransactional":false,"PropagateIngestionProperties":false}]''' | Out-Null
    Invoke-KustoMgmt -Command '.set-or-append SolarAppTelemetry <| SolarAppTelemetryTransform() | join kind=leftanti SolarAppTelemetry on Timestamp, ArrayId, SensorId' | Out-Null
    Invoke-KustoMgmt -Command '.alter table SolarAppTelemetry policy retention ''{"SoftDeletePeriod":"30.00:00:00","Recoverability":"Enabled"}''' | Out-Null
    Invoke-KustoMgmt -Command '.alter table SolarAppTelemetry policy caching hot = 7d' | Out-Null
    Invoke-KustoMgmt -Command '.alter-merge table SolarAppTelemetry policy mirroring dataformat=parquet with (IsEnabled=true, Backfill=true, TargetLatencyInMinutes=5)' | Out-Null
    Write-Host '  [OK] App telemetry bridge and OneLake mirroring enabled (5-minute target latency).' -ForegroundColor Green
}
if ($SkipSeed) {
    Write-Host '  [OK] Schema, mapping, seven update policies and two materialized views ready; seed skipped.' -ForegroundColor Green
    return
}

$plantRows = @(Import-Csv (Join-Path $DataFolder "DimSolarPlant.csv"))
if ((Get-KustoTableCount "PlantLocation") -eq 0) {
    $locationEvents = foreach ($plant in $plantRows) {
        [ordered]@{
            EventKind = 'PlantLocation'; Timestamp = [DateTime]::UtcNow.ToString('o')
            PlantId = $plant.PlantId; PlantName = $plant.PlantName; Region = $plant.Region
            Latitude = [double]$plant.Latitude; Longitude = [double]$plant.Longitude; CapacityMWc = [double]$plant.CapacityMWc
        } | ConvertTo-Json -Compress
    }
    Invoke-KustoMgmt -Command ".ingest inline into table SolarTelemetryRaw with (format='json', ingestionMappingReference='SolarRawJsonMapping') <|`n$($locationEvents -join "`n")" | Out-Null
    Write-Host "  [OK] PlantLocation ($($plantRows.Count) sites via update policy)" -ForegroundColor Green
} else {
    Write-Host "  [SKIP] PlantLocation already populated; no destructive refresh" -ForegroundColor Yellow
}

# -- Build lookups ---------------------------------------------------------
$arrayLookup = @{}
$arrayCsv = Join-Path $DataFolder "DimSolarArray.csv"
if (Test-Path $arrayCsv) { Import-Csv -Path $arrayCsv | ForEach-Object { $arrayLookup[$_.ArrayId] = $_.PlantId } }

$sensorLookup = @{}
$sensorCsv = Join-Path $DataFolder "DimSensor.csv"
if (Test-Path $sensorCsv) { Import-Csv -Path $sensorCsv | ForEach-Object { $sensorLookup[$_.SensorId] = @{ MinThreshold = [double]$_.MinThreshold; MaxThreshold = [double]$_.MaxThreshold } } }

function New-SolarDemoEvents {
    param(
        [object[]]$Arrays, [object[]]$Sensors, [object[]]$Plants, [object[]]$Maintenance,
        [datetime]$NowUtc, [int]$HistoryHours, [int]$StepMinutes, [string]$RunId
    )
    $sensorGroups = @{}
    foreach ($sensor in $Sensors) {
        if (-not $sensorGroups.ContainsKey($sensor.ArrayId)) { $sensorGroups[$sensor.ArrayId] = @() }
        $sensorGroups[$sensor.ArrayId] += $sensor
    }
    $steps = [int][math]::Floor($HistoryHours * 60 / $StepMinutes)
    for ($step = $steps; $step -ge 0; $step--) {
        $timestamp = $NowUtc.AddMinutes(-$step * $StepMinutes)
        $localHour = ($timestamp.Hour + $timestamp.Minute / 60.0 + 2) % 24
        $daylight = [math]::Max(0, [math]::Sin(($localHour - 7) * [math]::PI / 12))
        $arrayIndex = 0
        foreach ($array in $Arrays) {
            $irradiance = [math]::Round(980 * $daylight * (0.83 + 0.12 * [math]::Sin(($step + $arrayIndex) / 7.0)), 2)
            $ratio = if ($array.ArrayId -eq 'MARVILLE-PV-02' -and $step -le 12) { 0.0 } elseif ($array.ArrayId -eq 'CESTAS-PV-03') { 0.64 } elseif ($array.ArrayId -eq 'TOUL-PV-03') { 0.71 } else { 0.83 + 0.04 * [math]::Sin(($step + $arrayIndex) / 11.0) }
            $power = [math]::Round([double]$array.RatedCapacityKW * $irradiance / 1000 * $ratio, 2)
            $temperature = [math]::Round(16 + 34 * $daylight + 3 * [math]::Sin($arrayIndex), 2)
            $values = @{ AcPower = $power; Irradiance = $irradiance; ModuleTemp = $temperature; InverterLoad = [math]::Round(100 * $power / [double]$array.RatedCapacityKW, 2) }
            $anomaly = $ratio -lt 0.75 -and $irradiance -gt 100
            foreach ($sensor in $sensorGroups[$array.ArrayId]) {
                if (-not $values.ContainsKey($sensor.SensorType)) { continue }
                [ordered]@{
                    EventKind = 'Telemetry'; Timestamp = $timestamp.ToString('o'); ArrayId = $array.ArrayId; PlantId = $array.PlantId
                    SensorId = $sensor.SensorId; SensorType = $sensor.SensorType; Value = $values[$sensor.SensorType]; Unit = $sensor.Unit
                    Quality = 'Good'; IsAnomaly = $anomaly; Source = 'SyntheticDemo'; DemoRunId = $RunId
                }
            }
            [ordered]@{
                EventKind = 'EnergyMetric'; Timestamp = $timestamp.ToString('o'); ArrayId = $array.ArrayId; PlantId = $array.PlantId
                IrradianceWm2 = $irradiance; PowerOutputKW = $power; PerformanceRatio = [math]::Round($ratio, 4); ModuleTempC = $temperature
                InverterEfficiency = if ($ratio -eq 0) { 0.0 } else { 97.0 + [math]::Sin($arrayIndex) }; GridFrequencyHz = 50.0 + 0.03 * [math]::Sin($step / 5.0)
                Source = 'SyntheticDemo'; DemoRunId = $RunId
            }
            $arrayIndex++
        }
        foreach ($plant in $Plants) {
            [ordered]@{
                EventKind = 'WeatherMetric'; StationId = 'WS-' + $plant.PlantId; PlantId = $plant.PlantId; Timestamp = $timestamp.ToString('o')
                IrradianceWm2 = [math]::Round(900 * $daylight, 1); AmbientTempC = [math]::Round(12 + 11 * $daylight, 1)
                WindSpeedMs = [math]::Round(3.5 + 1.5 * [math]::Sin($step / 8.0), 1); HumidityPct = [math]::Round(76 - 25 * $daylight, 1)
                PressureHPa = 1015.0; CloudCoverPct = [math]::Round(20 + 12 * [math]::Sin($step / 7.0), 1); RainMm = 0.0
                Source = 'SyntheticDemo'; DemoRunId = $RunId
            }
        }
    }
    foreach ($plant in $Plants) {
        [ordered]@{
            EventKind = 'PlantLocation'; Timestamp = $NowUtc.ToString('o'); PlantId = $plant.PlantId; PlantName = $plant.PlantName
            Region = $plant.Region; Latitude = [double]$plant.Latitude; Longitude = [double]$plant.Longitude; CapacityMWc = [double]$plant.CapacityMWc
            Source = 'SyntheticDemo'; DemoRunId = $RunId
        }
        $siteArray = $Arrays | Where-Object { $_.PlantId -eq $plant.PlantId } | Select-Object -First 1
        for ($alertIndex = 0; $alertIndex -lt 4; $alertIndex++) {
            [ordered]@{
                EventKind = 'Alert'; EventId = "$RunId-$($plant.PlantId)-$alertIndex"; ArrayId = $siteArray.ArrayId; PlantId = $plant.PlantId
                Timestamp = $NowUtc.AddHours(-$alertIndex * 4).ToString('o'); AlertType = @('InverterFault', 'LowPerformanceRatio', 'ModuleHotspot', 'TrackerStall')[$alertIndex]
                Severity = @('Critical', 'High', 'Warning', 'Medium')[$alertIndex]; MetricValue = 0.64; ThresholdValue = 0.78
                Component = @('Inverter', 'Module', 'Module', 'Tracker')[$alertIndex]; Message = 'Simulated incident for the Solar RTI demo'
                IsAcknowledged = $alertIndex -gt 1; Source = 'SyntheticDemo'; DemoRunId = $RunId
            }
        }
    }
    foreach ($maintenanceEvent in $Maintenance) {
        [ordered]@{
            EventKind = 'MaintenanceMetric'; EventId = "$RunId-$($maintenanceEvent.EventId)"; ArrayId = $maintenanceEvent.ArrayId
            PlantId = ($Arrays | Where-Object { $_.ArrayId -eq $maintenanceEvent.ArrayId } | Select-Object -First 1).PlantId
            Timestamp = $NowUtc.AddHours(-2).ToString('o'); EventType = $maintenanceEvent.EventType; Component = $maintenanceEvent.Component
            DurationHours = [double]$maintenanceEvent.DurationHours; CostUSD = [double]$maintenanceEvent.CostUSD
            TechnicianId = $maintenanceEvent.TechnicianId; Status = $maintenanceEvent.Status; Source = 'SyntheticDemo'; DemoRunId = $RunId
        }
    }
}

if ($DemoHistoryHours -gt 0) {
    if (-not $DemoRunId) { $DemoRunId = 'solar-demo-' + [DateTime]::UtcNow.ToString('yyyyMMdd') }
    if ($DemoRunId -notmatch '^[A-Za-z0-9_-]+$') { throw 'DemoRunId must contain only letters, digits, underscores or hyphens.' }
    $demoEvents = @(New-SolarDemoEvents -Arrays @(Import-Csv $arrayCsv) -Sensors @(Import-Csv $sensorCsv) -Plants $plantRows -Maintenance @(Import-Csv (Join-Path $DataFolder 'FactMaintenanceEvent.csv')) -NowUtc ([DateTime]::UtcNow) -HistoryHours $DemoHistoryHours -StepMinutes $DemoStepMinutes -RunId $DemoRunId)
    $countBody = @{ db = $KqlDatabaseName; csl = "SolarTelemetryRaw | where DemoRunId == '$DemoRunId' | count" } | ConvertTo-Json
    $countResult = Invoke-RestMethod -Method Post -Uri "$QueryServiceUri/v1/rest/query" -Headers @{ Authorization = "Bearer $kustoToken" } -Body $countBody -ContentType 'application/json'
    $existingDemoCount = [long]$countResult.Tables[0].Rows[0][0]
    if ($existingDemoCount -eq $demoEvents.Count) {
        Write-Host "  [SKIP] Demo run $DemoRunId already complete ($existingDemoCount events)." -ForegroundColor Yellow
    } elseif ($existingDemoCount -gt 0) {
        throw "Demo run $DemoRunId has $existingDemoCount of $($demoEvents.Count) events; refusing to duplicate a partial seed."
    } else {
        for ($batchIndex = 0; $batchIndex -lt $demoEvents.Count; $batchIndex += 500) {
            $lastIndex = [math]::Min($batchIndex + 499, $demoEvents.Count - 1)
            $lines = @($demoEvents[$batchIndex..$lastIndex] | ForEach-Object { $_ | ConvertTo-Json -Depth 4 -Compress })
            Invoke-KustoMgmt -Command ".ingest inline into table SolarTelemetryRaw with (format='json', ingestionMappingReference='SolarRawJsonMapping') <|`n$($lines -join "`n")" | Out-Null
        }
        Write-Host "  [OK] $($demoEvents.Count) synthetic events over $DemoHistoryHours hours, routed by update policies." -ForegroundColor Green
    }
    return
}

# -- Seed Bronze raw table; Update Policies create curated stream tables --
Write-Host "`n[Step 2] Seeding SolarTelemetryRaw (Update Policies populate RTI tables)..." -ForegroundColor Cyan
$rawCount = Get-KustoTableCount "ArrayReading"
if ($rawCount -eq 0) {
    $telemetry = Import-Csv -Path (Join-Path $DataFolder "SensorTelemetry.csv")
    $latestSampleTime = $telemetry | ForEach-Object { [DateTimeOffset]::Parse($_.Timestamp).ToUniversalTime() } | Sort-Object | Select-Object -Last 1
    $timestampOffset = [DateTimeOffset]::UtcNow - $latestSampleTime
    $jsonLines = foreach ($row in $telemetry) {
        $plantId = $arrayLookup[$row.ArrayId]
        if (-not $plantId) { $plantId = "UNKNOWN" }
        $value = [double]$row.Value
        $sensor = $sensorLookup[$row.SensorId]
        $isAnomaly = if ($sensor) { $value -lt $sensor.MinThreshold -or $value -gt $sensor.MaxThreshold } else { $false }
        $eventTimestamp = ([DateTimeOffset]::Parse($row.Timestamp).ToUniversalTime() + $timestampOffset).ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
        [ordered]@{
            Timestamp = $eventTimestamp; ArrayId = $row.ArrayId; PlantId = $plantId; SensorId = $row.SensorId
            SensorType = $row.SensorType; Value = $value; Unit = $row.Unit; Quality = $row.Quality
            IsAnomaly = [bool]$isAnomaly; EventKind = "Telemetry"
        } | ConvertTo-Json -Compress
    }
    for ($i = 0; $i -lt $jsonLines.Count; $i += 50) {
        $batch = $jsonLines[$i..([Math]::Min($i + 49, $jsonLines.Count - 1))]
        Invoke-KustoMgmt -Command ".ingest inline into table SolarTelemetryRaw with (format='json', ingestionMappingReference='SolarRawJsonMapping') <|`n$($batch -join "`n")" | Out-Null
    }
    Write-Host "  [OK] SolarTelemetryRaw seeded ($($jsonLines.Count) events)" -ForegroundColor Green
} else { Write-Host "  [SKIP] SolarTelemetryRaw already contains $rawCount rows; no duplicate seed" -ForegroundColor Yellow }

# -- INGEST ArrayAlert -----------------------------------------------------
Write-Host "`n[Step 3] Ingesting ArrayAlert sample data..." -ForegroundColor Cyan

$alertData = @(
    "SA-001,CESTAS-PV-01,CESTAS,2025-12-01T10:00:00,LowPerformanceRatio,High,0.62,0.75,Inverter,Performance ratio below expected for irradiance,false"
    "SA-002,CESTAS-PV-03,CESTAS,2025-12-01T12:00:00,HighModuleTemp,Warning,68.0,65.0,Module,Module temperature elevated reducing efficiency,true"
    "SA-003,MARVILLE-PV-02,MARVILLE,2025-12-01T11:00:00,InverterFault,Critical,0.0,1.0,Inverter,Inverter tripped offline no AC output,false"
    "SA-004,TOUL-PV-01,TOUL,2025-12-01T13:00:00,StringOpenCircuit,High,0.0,10.0,PanelString,String voltage zero possible open circuit,false"
    "SA-005,MEES-PV-02,MEES,2025-12-01T10:30:00,SoilingLoss,Medium,0.70,0.80,Module,Estimated soiling loss above threshold,true"
    "SA-006,GABARDAN-PV-01,GABARDAN,2025-12-01T14:00:00,TrackerStall,High,0.0,1.0,Tracker,Single-axis tracker not following sun,false"
    "SA-007,MASSANGIS-PV-03,MASSANGIS,2025-12-01T12:30:00,GridFrequencyDeviation,Medium,49.4,49.8,Transformer,Grid frequency below nominal band,true"
    "SA-008,CESTAS-PV-05,CESTAS,2025-12-01T11:30:00,HighInverterLoad,Warning,96.0,95.0,Inverter,Inverter load approaching clipping limit,true"
    "SA-009,MARVILLE-PV-04,MARVILLE,2025-12-01T09:30:00,LowIrradianceOutput,Low,120.0,150.0,Sensor,Pyranometer reading lower than adjacent arrays,true"
    "SA-010,TOUL-PV-03,TOUL,2025-12-01T15:00:00,ModuleHotspot,Critical,85.0,80.0,Module,Thermal hotspot detected on module backsheet,false"
    "SA-011,MEES-PV-04,MEES,2025-12-01T13:30:00,DCArcFault,Critical,0.0,1.0,PanelString,DC arc fault protection triggered,false"
    "SA-012,GABARDAN-PV-04,GABARDAN,2025-12-01T10:15:00,TransformerOverTemp,High,92.0,85.0,Transformer,Step-up transformer temperature high,false"
)
try { if ((Get-KustoTableCount 'ArrayAlert') -eq 0) { Invoke-KustoMgmt -Command ".ingest inline into table ArrayAlert with (format='csv') <|`n$($alertData -join "`n")" -Description "Ingesting 12 ArrayAlert rows..." | Out-Null; Write-Host "  [OK] ArrayAlert (12 rows)" -ForegroundColor Green } }
catch { Write-Host "  [WARN] ArrayAlert: $_" -ForegroundColor Yellow }

# -- INGEST EnergyMetric ---------------------------------------------------
Write-Host "`n[Step 4] Ingesting EnergyMetric..." -ForegroundColor Cyan

$energyCsv = Join-Path $DataFolder "FactEnergyProduction.csv"
if ((Test-Path $energyCsv) -and (Get-KustoTableCount 'EnergyMetric') -eq 0) {
    $energyRows = Import-Csv -Path $energyCsv
    $eLines = @()
    foreach ($row in $energyRows) {
        $plantId = $arrayLookup[$row.ArrayId]; if (-not $plantId) { $plantId = "UNKNOWN" }
        $ts = "$($row.Date)T$(([string]$row.Hour).PadLeft(2,'0')):00:00Z"
        $eLines += "$($row.ArrayId),$plantId,$ts,$($row.IrradianceWm2),$($row.PowerOutputKW),$($row.PerformanceRatio),$($row.ModuleTempC),$($row.InverterEfficiency),$($row.GridFrequencyHz)"
    }
    for ($i = 0; $i -lt $eLines.Count; $i += 50) {
        $batch = $eLines[$i..([Math]::Min($i + 49, $eLines.Count - 1))]
        try { Invoke-KustoMgmt -Command ".ingest inline into table EnergyMetric with (format='csv') <|`n$($batch -join "`n")" | Out-Null } catch { Write-Warning "EnergyMetric batch ingest failed (non-fatal): $($_.Exception.Message)" }
    }
    Write-Host "  [OK] EnergyMetric ($($eLines.Count) rows)" -ForegroundColor Green
} else { Write-Host "  [SKIP] FactEnergyProduction.csv not found" -ForegroundColor Yellow }

# -- INGEST WeatherMetric --------------------------------------------------
Write-Host "`n[Step 5] Ingesting WeatherMetric sample data..." -ForegroundColor Cyan

$weatherData = @(
    "WS-CESTAS,CESTAS,2025-12-01T08:00:00,310,9.0,3.5,72.0,1016.0,45.0,0.0"
    "WS-CESTAS,CESTAS,2025-12-01T10:00:00,680,13.5,4.0,60.0,1015.5,20.0,0.0"
    "WS-CESTAS,CESTAS,2025-12-01T12:00:00,905,18.0,5.0,52.0,1015.0,10.0,0.0"
    "WS-CESTAS,CESTAS,2025-12-01T14:00:00,720,17.0,4.5,55.0,1014.5,15.0,0.0"
    "WS-MARVILLE,MARVILLE,2025-12-01T08:00:00,220,4.0,5.5,80.0,1012.0,70.0,0.2"
    "WS-MARVILLE,MARVILLE,2025-12-01T10:00:00,540,8.5,6.0,68.0,1011.5,40.0,0.0"
    "WS-MARVILLE,MARVILLE,2025-12-01T12:00:00,760,12.0,6.5,58.0,1011.0,25.0,0.0"
    "WS-MARVILLE,MARVILLE,2025-12-01T14:00:00,590,11.0,5.0,62.0,1010.5,30.0,0.0"
    "WS-TOUL,TOUL,2025-12-01T08:00:00,240,3.0,4.0,82.0,1013.0,65.0,0.1"
    "WS-TOUL,TOUL,2025-12-01T10:00:00,560,7.0,4.5,70.0,1012.5,35.0,0.0"
    "WS-TOUL,TOUL,2025-12-01T12:00:00,790,11.0,5.0,60.0,1012.0,20.0,0.0"
    "WS-TOUL,TOUL,2025-12-01T14:00:00,610,10.0,4.0,64.0,1011.5,28.0,0.0"
    "WS-MEES,MEES,2025-12-01T08:00:00,360,11.0,2.5,55.0,1018.0,15.0,0.0"
    "WS-MEES,MEES,2025-12-01T10:00:00,720,16.0,3.0,45.0,1017.5,8.0,0.0"
    "WS-MEES,MEES,2025-12-01T12:00:00,960,21.0,3.5,38.0,1017.0,5.0,0.0"
    "WS-MEES,MEES,2025-12-01T14:00:00,770,20.0,3.0,42.0,1016.5,10.0,0.0"
    "WS-GABARDAN,GABARDAN,2025-12-01T08:00:00,300,8.5,3.0,74.0,1016.5,40.0,0.0"
    "WS-GABARDAN,GABARDAN,2025-12-01T10:00:00,660,13.0,3.5,62.0,1016.0,22.0,0.0"
    "WS-GABARDAN,GABARDAN,2025-12-01T12:00:00,890,17.5,4.0,54.0,1015.5,12.0,0.0"
    "WS-GABARDAN,GABARDAN,2025-12-01T14:00:00,700,16.5,3.5,57.0,1015.0,16.0,0.0"
    "WS-MASSANGIS,MASSANGIS,2025-12-01T08:00:00,280,6.0,4.5,78.0,1014.0,50.0,0.0"
    "WS-MASSANGIS,MASSANGIS,2025-12-01T10:00:00,620,10.5,5.0,66.0,1013.5,30.0,0.0"
    "WS-MASSANGIS,MASSANGIS,2025-12-01T12:00:00,850,15.0,5.5,58.0,1013.0,18.0,0.0"
    "WS-MASSANGIS,MASSANGIS,2025-12-01T14:00:00,660,14.0,4.5,61.0,1012.5,22.0,0.0"
)
try { if ((Get-KustoTableCount 'WeatherMetric') -eq 0) { Invoke-KustoMgmt -Command ".ingest inline into table WeatherMetric with (format='csv') <|`n$($weatherData -join "`n")" -Description "Ingesting 24 WeatherMetric rows..." | Out-Null; Write-Host "  [OK] WeatherMetric (24 rows)" -ForegroundColor Green } }
catch { Write-Host "  [WARN] WeatherMetric: $_" -ForegroundColor Yellow }

# -- INGEST MaintenanceMetric ----------------------------------------------
Write-Host "`n[Step 6] Ingesting MaintenanceMetric..." -ForegroundColor Cyan

$maintCsv = Join-Path $DataFolder "FactMaintenanceEvent.csv"
if ((Test-Path $maintCsv) -and (Get-KustoTableCount 'MaintenanceMetric') -eq 0) {
    $maintRows = Import-Csv -Path $maintCsv
    $mLines = @()
    foreach ($row in $maintRows) {
        $plantId = $arrayLookup[$row.ArrayId]; if (-not $plantId) { $plantId = "UNKNOWN" }
        $mLines += "$($row.EventId),$($row.ArrayId),$plantId,$($row.ScheduledDate),$($row.EventType),$($row.Component),$($row.DurationHours),$($row.CostUSD),$($row.TechnicianId),$($row.Status)"
    }
    for ($i = 0; $i -lt $mLines.Count; $i += 50) {
        $batch = $mLines[$i..([Math]::Min($i + 49, $mLines.Count - 1))]
        try { Invoke-KustoMgmt -Command ".ingest inline into table MaintenanceMetric with (format='csv') <|`n$($batch -join "`n")" | Out-Null } catch { Write-Warning "MaintenanceMetric batch ingest failed (non-fatal): $($_.Exception.Message)" }
    }
    Write-Host "  [OK] MaintenanceMetric ($($mLines.Count) rows)" -ForegroundColor Green
} else { Write-Host "  [SKIP] FactMaintenanceEvent.csv not found" -ForegroundColor Yellow }

Write-Host "`n=== Solar Farm KQL Tables Complete ===" -ForegroundColor Cyan
