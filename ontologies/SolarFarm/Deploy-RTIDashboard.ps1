<#
.SYNOPSIS
    Deploy a Real-Time Intelligence (KQL) Dashboard for Solar Farm telemetry.
.DESCRIPTION
    Creates a two-page operations and pipeline dashboard plus a standalone Fabric Map.
    Queries are executed against the target Eventhouse before definitions are published.
    Latest-state materialized views keep map positions unique and production current.
#>
param(
    [Parameter(Mandatory=$true)]  [string]$WorkspaceId,
    [Parameter(Mandatory=$false)] [string]$KqlDatabaseId,
    [Parameter(Mandatory=$false)] [string]$QueryServiceUri,
    [Parameter(Mandatory=$false)] [string]$DashboardName = "SolarFarmDashboard",
    [string]$MapName = 'SolarFarmLiveMap',
    [switch]$DefinitionOnly
)

$ErrorActionPreference = 'Stop'
$apiBase = "https://api.fabric.microsoft.com/v1"
$kqlDbName = 'SolarTelemetryEH'
if (-not $DefinitionOnly) {
    $token = (Get-AzAccessToken -ResourceUrl "https://api.fabric.microsoft.com").Token
    $headers = @{ "Authorization" = "Bearer $token"; "Content-Type" = "application/json" }
    if (-not $KqlDatabaseId -or -not $QueryServiceUri) {
        $allItems = (Invoke-RestMethod -Uri "$apiBase/workspaces/$WorkspaceId/items" -Headers $headers).value
        if (-not $KqlDatabaseId) { $KqlDatabaseId = ($allItems | Where-Object { $_.type -eq 'KQLDatabase' -and $_.displayName -eq $kqlDbName } | Select-Object -First 1).id }
        if (-not $QueryServiceUri) {
            $eventhouse = $allItems | Where-Object { $_.type -eq 'Eventhouse' -and $_.displayName -eq $kqlDbName } | Select-Object -First 1
            if ($eventhouse) { $QueryServiceUri = (Invoke-RestMethod -Uri "$apiBase/workspaces/$WorkspaceId/eventhouses/$($eventhouse.id)" -Headers $headers).properties.queryServiceUri }
        }
    }
    if (-not $KqlDatabaseId -or -not $QueryServiceUri) { throw 'SolarTelemetryEH and its KQL database must exist before publishing.' }
    $kqlDbName = (Invoke-RestMethod -Uri "$apiBase/workspaces/$WorkspaceId/kqlDatabases/$KqlDatabaseId" -Headers $headers).displayName
}

$dataSourceId = [guid]::NewGuid().ToString()
$pageId = [guid]::NewGuid().ToString()
$pipelinePageId = [guid]::NewGuid().ToString()

function New-VisualOptions {
    param([string]$XColumn, [string[]]$YColumns, [string[]]$SeriesColumns)
    return @{
        xColumn = $XColumn; yColumns = $YColumns; yAxisMinimumValue = 0; yAxisMaximumValue = $null
        seriesColumns = $SeriesColumns; hideLegend = $false; xColumnTitle = ""; yColumnTitle = ""; horizontalLine = ""; verticalLine = ""
        xAxisScale = "linear"; yAxisScale = "linear"; crossFilterDisabled = $false; hideTileTitle = $false
        multipleYAxes = @{ base = @{ id = "-1"; columns = @(); label = ""; yAxisMinimumValue = $null; yAxisMaximumValue = $null; yAxisScale = "linear"; horizontalLines = @() }; additional = @(); showMultiplePanels = $false }
    }
}

$fleetMapQuery = @'
let production = SolarArrayEnergyLatest | summarize PowerMW = round(sum(PowerOutputKW) / 1000, 2), LastSeen = max(Timestamp), PerformancePct = round(avg(PerformanceRatio) * 100, 1) by PlantId;
let incidents = ArrayAlert | where Timestamp > ago(24h) | summarize arg_max(Timestamp, *) by AlertId | summarize OpenAlerts = countif(IsAcknowledged == false), CriticalAlerts = countif(IsAcknowledged == false and Severity == "Critical") by PlantId;
SolarPlantLocationsLatest
| join kind=leftouter production on PlantId
| join kind=leftouter incidents on PlantId
| extend OpenAlerts = coalesce(OpenAlerts, long(0)), CriticalAlerts = coalesce(CriticalAlerts, long(0))
| extend Health = case(isnull(LastSeen) or LastSeen < ago(30m), "Stale", CriticalAlerts > 0, "Critical", OpenAlerts > 0, "Attention", "Healthy")
| project PlantId, PlantName, Region, Latitude, Longitude, CapacityMWc, PowerMW, PerformancePct, OpenAlerts, CriticalAlerts, Health, LastSeen
'@
$incidentMapQuery = $fleetMapQuery + "`n| where OpenAlerts > 0"

$tileSpecs = @(
    @{ title = 'Latest production (MW)'; type = 'stat'; x = 0; y = 0; w = 6; h = 3; query = 'SolarArrayEnergyLatest | summarize ProductionMW = round(sum(PowerOutputKW) / 1000, 2)' },
    @{ title = 'Daylight performance (%)'; type = 'stat'; x = 6; y = 0; w = 6; h = 3; query = 'EnergyMetric | where Timestamp > ago(24h) and IrradianceWm2 > 100 | summarize PerformancePct = round(avg(PerformanceRatio) * 100, 1)' },
    @{ title = 'Critical incidents'; type = 'stat'; x = 12; y = 0; w = 6; h = 3; query = 'ArrayAlert | where Timestamp > ago(24h) | summarize arg_max(Timestamp, *) by AlertId | summarize CriticalIncidents = countif(Severity == "Critical" and IsAcknowledged == false)' },
    @{ title = 'Installed capacity (MWp)'; type = 'stat'; x = 18; y = 0; w = 6; h = 3; query = 'SolarPlantLocationsLatest | summarize CapacityMWp = sum(CapacityMWc)' },
    @{ title = 'France | six solar plants'; type = 'map'; x = 0; y = 3; w = 14; h = 9; query = $fleetMapQuery; xColumn = 'Latitude'; yColumns = @('Longitude'); series = @('PlantName') },
    @{ title = "Array Power Output Over Time"; type = 'line'; x = 14; y = 3; w = 10; h = 5; xColumn = 'Timestamp'; yColumns = @('PowerMW'); query = @'
ArrayTelemetry
| where Timestamp > ago(24h)
| summarize ArrayPowerKW = avg(PowerOutputKW) by bin(Timestamp, 15m), ArrayId
| summarize PowerMW = round(sum(ArrayPowerKW) / 1000, 2) by Timestamp
| order by Timestamp asc
'@ },
    @{ title = 'Daylight yield by plant (%)'; type = 'bar'; x = 14; y = 8; w = 10; h = 4; xColumn = 'PlantId'; yColumns = @('PerformancePct'); query = 'EnergyMetric | where Timestamp > ago(24h) and IrradianceWm2 > 100 | summarize PerformancePct = round(avg(PerformanceRatio) * 100, 1) by PlantId | order by PerformancePct asc' },
    @{ title = 'Incident triage | unacknowledged'; type = 'table'; x = 0; y = 12; w = 14; h = 6; query = 'ArrayAlert | where Timestamp > ago(24h) | summarize arg_max(Timestamp, *) by AlertId | where IsAcknowledged == false | project Timestamp, PlantId, ArrayId, Severity, AlertType, Component, Message | order by Timestamp desc' },
    @{ title = 'Current weather | six stations'; type = 'table'; x = 14; y = 12; w = 10; h = 6; query = 'WeatherMetric | summarize arg_max(Timestamp, *) by StationId | project PlantId, IrradianceWm2, AmbientTempC, WindSpeedMs, CloudCoverPct, Timestamp | order by PlantId asc' },
    @{ title = 'Maintenance cost by component (USD)'; type = 'bar'; x = 0; y = 18; w = 12; h = 5; xColumn = 'Component'; yColumns = @('CostUSD'); query = 'MaintenanceMetric | where Timestamp > ago(24h) | summarize arg_max(Timestamp, *) by EventId | summarize CostUSD = sum(CostUSD) by Component | order by CostUSD desc' },
    @{ title = 'Irradiance versus production'; type = 'scatter'; x = 12; y = 18; w = 12; h = 5; xColumn = 'IrradianceWm2'; yColumns = @('PowerOutputKW'); series = @('PlantId'); query = 'EnergyMetric | where Timestamp > ago(24h) and IrradianceWm2 > 100 | project IrradianceWm2, PowerOutputKW, PlantId | take 1000' },
    @{ title = 'Raw events | last 24 hours'; type = 'stat'; page = 'pipeline'; x = 0; y = 0; w = 6; h = 3; query = 'SolarTelemetryRaw | where Timestamp > ago(24h) | summarize Events = count()' },
    @{ title = 'Last event age (seconds)'; type = 'stat'; page = 'pipeline'; x = 6; y = 0; w = 6; h = 3; query = 'SolarTelemetryRaw | summarize LastEvent = max(Timestamp) | project AgeSeconds = datetime_diff("second", now(), LastEvent)' },
    @{ title = 'Good sensor quality (%)'; type = 'stat'; page = 'pipeline'; x = 12; y = 0; w = 6; h = 3; query = 'ArrayReading | where Timestamp > ago(24h) | summarize Good = countif(Quality == "Good"), Total = count() | project GoodPct = iff(Total == 0, real(null), round(100.0 * Good / Total, 2))' },
    @{ title = 'Routed event kinds'; type = 'stat'; page = 'pipeline'; x = 18; y = 0; w = 6; h = 3; query = 'SolarTelemetryRaw | where Timestamp > ago(24h) and isnotempty(EventKind) | summarize Kinds = dcount(EventKind)' },
    @{ title = 'Incidents | location update policy'; type = 'map'; page = 'pipeline'; x = 0; y = 3; w = 12; h = 7; query = $incidentMapQuery; xColumn = 'Latitude'; yColumns = @('Longitude'); series = @('Health') },
    @{ title = 'Raw event timeline | simulated history'; type = 'line'; page = 'pipeline'; x = 12; y = 3; w = 12; h = 7; xColumn = 'Timestamp'; yColumns = @('Events'); series = @('EventKind'); query = 'SolarTelemetryRaw | where Timestamp > ago(24h) | summarize Events = count() by bin(Timestamp, 15m), EventKind | order by Timestamp asc' },
    @{ title = 'Update policy outputs | seven tables'; type = 'table'; page = 'pipeline'; x = 0; y = 10; w = 12; h = 6; query = 'union withsource=TableName ArrayReading, ArrayTelemetry, ArrayAlert, EnergyMetric, WeatherMetric, MaintenanceMetric, PlantLocation | extend EventTime = coalesce(Timestamp, LastUpdated) | summarize Rows = count(), LastEvent = max(EventTime) by TableName | order by TableName asc' },
    @{ title = 'Raw routing mix'; type = 'bar'; page = 'pipeline'; x = 12; y = 10; w = 12; h = 6; xColumn = 'EventKind'; yColumns = @('Events'); query = 'SolarTelemetryRaw | where Timestamp > ago(24h) and isnotempty(EventKind) | summarize Events = count() by EventKind | order by Events desc' },
    @{ title = 'Maintenance interventions'; type = 'table'; page = 'pipeline'; x = 0; y = 16; w = 12; h = 6; query = 'MaintenanceMetric | where Timestamp > ago(24h) | summarize arg_max(Timestamp, *) by EventId | project PlantId, ArrayId, Component, TechnicianId, Status, DurationHours, CostUSD | order by CostUSD desc' },
    @{ title = 'Arrays below target | daylight only'; type = 'table'; page = 'pipeline'; x = 12; y = 16; w = 12; h = 6; query = @'
EnergyMetric
| where Timestamp > ago(24h) and IrradianceWm2 > 100
| summarize PerformancePct = round(avg(PerformanceRatio) * 100, 1), PowerKW = round(avg(PowerOutputKW), 1) by ArrayId, PlantId
| where PerformancePct < 78
| order by PerformancePct asc
'@ }
)

$tiles = @()
$queries = @()
foreach ($spec in $tileSpecs) {
    $queryId = [guid]::NewGuid().ToString()
    $queries += @{ id = $queryId; text = $spec.query; dataSource = @{ kind = 'inline'; dataSourceId = $dataSourceId }; usedVariables = @() }
    $tiles += @{
        id = [guid]::NewGuid().ToString(); title = $spec.title
        layout = @{ x = $spec.x; y = $spec.y; width = $spec.w; height = $spec.h }
        pageId = if ($spec.page -eq 'pipeline') { $pipelinePageId } else { $pageId }
        visualType = if ($spec.type -eq 'stat') { 'card' } else { $spec.type }
        visualOptions = New-VisualOptions -XColumn $spec.xColumn -YColumns $spec.yColumns -SeriesColumns $spec.series
        queryRef = @{ kind = 'query'; queryId = $queryId }
    }
}

$dashboard = @{
    schema_version = "52"
    title = $DashboardName
    autoRefresh = @{ enabled = $true; defaultInterval = "10s"; minInterval = "10s" }
    dataSources = @( @{ id = $dataSourceId; scopeId = "kusto"; name = $kqlDbName; clusterUri = $QueryServiceUri; database = $kqlDbName; kind = "manual-kusto" } )
    pages = @( @{ id = $pageId; name = 'Solar operations | simulated' }, @{ id = $pipelinePageId; name = 'RTI pipeline | simulated' } )
    tiles = $tiles
    queries = $queries
    baseQueries = @()
    parameters = @()
}

$layerId = [guid]::NewGuid().ToString()
$mapDefinition = @{
    '$schema' = 'https://developer.microsoft.com/json-schemas/fabric/item/map/definition/2.0.0/schema.json'
    basemap = @{ options = @{ center = @(2.6, 46.4); zoom = 5.4; style = 'road'; language = 'fr'; showLabels = $true }; controls = @{ zoom = $true; scale = $true; compass = $true; style = $true }; theme = 'colorBlindSafe' }
    dataSources = @(@{ itemType = 'KQLDatabase'; workspaceId = $WorkspaceId; itemId = $KqlDatabaseId })
    iconSources = @()
    layerSources = @(@{ id = $layerId; name = 'Solar plants | simulated'; type = 'kusto'; itemId = $KqlDatabaseId; refreshIntervalMs = 10000; options = @{ cluster = $false } })
    layerSettings = @(@{
        id = [guid]::NewGuid().ToString(); name = 'Solar fleet | live RTI'; sourceId = $layerId
        latitudeColumnName = 'Latitude'; longitudeColumnName = 'Longitude'
        options = @{
            visible = $true; pointLayerType = 'bubble'; enablePopups = $true
            bubbleOptions = @{ color = '#087F8C'; strokeColor = '#FFFFFF'; strokeWidth = 2; sizeType = 'data-driven'; sizeProperty = 'CapacityMWc'; radius = 14; opacity = 0.9 }
            dataLabelKeys = @('PlantName'); dataLabelOptions = @{ enabled = $true; color = '#152A32'; size = 13; textStrokeColor = '#FFFFFF'; textStrokeWidth = 2; allowOverlap = $false }
            tooltipKeys = @('PlantName', 'Region', 'CapacityMWc', 'PowerMW', 'PerformancePct', 'OpenAlerts', 'Health', 'LastSeen')
        }
    })
}

if ($DefinitionOnly) { return @{ Dashboard = $dashboard; Map = $mapDefinition; MapQuery = $fleetMapQuery; LayerId = $layerId } }

$kustoToken = (Get-AzAccessToken -ResourceUrl 'https://kusto.kusto.windows.net').Token
$kustoHeaders = @{ Authorization = "Bearer $kustoToken" }
foreach ($spec in $tileSpecs) {
    $queryBody = @{ db = $kqlDbName; csl = $spec.query } | ConvertTo-Json -Depth 5
    try { Invoke-RestMethod -Method Post -Uri "$QueryServiceUri/v1/rest/query" -Headers $kustoHeaders -Body ([Text.Encoding]::UTF8.GetBytes($queryBody)) -ContentType 'application/json; charset=utf-8' -TimeoutSec 60 | Out-Null }
    catch { throw "Tile query failed ($($spec.title)): $($_.Exception.Message) $($_.ErrorDetails.Message)" }
}
Write-Host "  [OK] All $($tileSpecs.Count) dashboard queries validated against $kqlDbName." -ForegroundColor Green

function Upsert-SolarFabricItem {
    param([string]$Name, [string]$Type, [object[]]$Parts)
    $items = (Invoke-RestMethod -Uri "$apiBase/workspaces/$WorkspaceId/items?type=$Type" -Headers $headers).value
    $existingItem = $items | Where-Object { $_.displayName -eq $Name } | Select-Object -First 1
    $request = @{ definition = @{ parts = $Parts } }
    $uri = "$apiBase/workspaces/$WorkspaceId/items"
    if ($existingItem) { $uri += "/$($existingItem.id)/updateDefinition" } else { $request.displayName = $Name; $request.type = $Type }
    $response = Invoke-WebRequest -Method Post -Uri $uri -Headers $headers -Body ([Text.Encoding]::UTF8.GetBytes(($request | ConvertTo-Json -Depth 12 -Compress))) -ContentType 'application/json; charset=utf-8' -UseBasicParsing -TimeoutSec 60
    if ($response.StatusCode -eq 202) {
        $location = @($response.Headers['Location'])[0]
        $retryHeader = @($response.Headers['Retry-After'])[0]
        $retrySeconds = if ($retryHeader) { [int]$retryHeader } else { 3 }
        if (-not $location) { throw "Missing long-running operation URL for $Name." }
        $succeeded = $false
        for ($attempt = 0; $attempt -lt 30; $attempt++) {
            Start-Sleep -Seconds $retrySeconds
            $operation = Invoke-RestMethod -Uri $location -Headers $headers -TimeoutSec 60
            if ($operation.status -eq 'Succeeded') { $succeeded = $true; break }
            if ($operation.status -in @('Failed', 'Cancelled')) { throw "Publishing $Name failed: $($operation.error | ConvertTo-Json -Compress)" }
        }
        if (-not $succeeded) { throw "Publishing $Name did not complete within the bounded polling window." }
    }
    $published = (Invoke-RestMethod -Uri "$apiBase/workspaces/$WorkspaceId/items?type=$Type" -Headers $headers).value | Where-Object { $_.displayName -eq $Name } | Select-Object -First 1
    if (-not $published) { throw "Published $Name could not be verified in the workspace." }
    Write-Host "  [OK] $Type $Name : $($published.id)" -ForegroundColor Green
    return $published.id
}

$dashboardParts = @(@{ path = 'RealTimeDashboard.json'; payload = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes(($dashboard | ConvertTo-Json -Depth 25 -Compress))); payloadType = 'InlineBase64' })
$dashboardId = Upsert-SolarFabricItem -Name $DashboardName -Type 'KQLDashboard' -Parts $dashboardParts
if ($MapName) {
    $mapParts = @(
        @{ path = 'map.json'; payload = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes(($mapDefinition | ConvertTo-Json -Depth 25 -Compress))); payloadType = 'InlineBase64' },
        @{ path = "queries/layerSource-$layerId.kql"; payload = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($fleetMapQuery)); payloadType = 'InlineBase64' }
    )
    $mapId = Upsert-SolarFabricItem -Name $MapName -Type 'Map' -Parts $mapParts
}
Write-Host "Dashboard: https://app.fabric.microsoft.com/groups/$WorkspaceId/kustodashboards/$dashboardId"
Write-Host "=== Solar RTI dashboard and Map deployment complete ===" -ForegroundColor Cyan
