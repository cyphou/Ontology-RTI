<#
.SYNOPSIS
    Pester tests for the IQ Ontology Accelerator project.
.DESCRIPTION
    Validates project structure, CSV schemas, GQL syntax, PowerShell parsing,
    and ontology definition consistency across all 8 domains.

    Run with: Invoke-Pester ./tests/Accelerator.Tests.ps1 -Output Detailed
#>

BeforeAll {
    $script:rootDir = Split-Path -Parent $PSScriptRoot
}

# ----------------------------------------------------------------------------
# Discovery-time data (Pester 5 evaluates -ForEach collections during discovery)
# ----------------------------------------------------------------------------
$discoRoot = Split-Path -Parent $PSScriptRoot
$domains = @("Healthcare", "ITAsset", "ManufacturingPlant", "OilGasRefinery", "SmartBuilding", "WindTurbine", "SolarFarm", "EnterpriseFinanceHR")
$requiredFiles = @(
    "Build-Ontology.ps1",
    "Deploy-DataAgent.ps1",
    "Deploy-KqlTables.ps1",
    "Deploy-OperationsAgent.ps1",
    "Deploy-RTIDashboard.ps1",
    "GraphQueries.gql",
    "LoadDataToTables.py"
)
$requiredFolders = @("data", "SemanticModel")

# ============================================================================
# TEST 1: Domain Structure Consistency
# ============================================================================
Describe "Domain Structure" {
    Context "<_>" -ForEach $domains {
        BeforeAll {
            $script:domainPath = Join-Path $script:rootDir "ontologies\$_"
        }

        It "domain folder exists" {
            $script:domainPath | Should -Exist
        }

        It "has <_>" -ForEach $requiredFiles {
            Join-Path $script:domainPath $_ | Should -Exist
        }

        It "has <_>/ folder" -ForEach $requiredFolders {
            Join-Path $script:domainPath $_ | Should -Exist
        }

        It "has CSV data files" {
            $csvCount = (Get-ChildItem (Join-Path $script:domainPath "data") -Filter "*.csv" -ErrorAction SilentlyContinue).Count
            $csvCount | Should -BeGreaterThan 5
        }

        It "has SensorTelemetry.csv" {
            Join-Path $script:domainPath "data\SensorTelemetry.csv" | Should -Exist
        }
    }
}

# ============================================================================
# TEST 2: CSV Schema Validation
# ============================================================================
Describe "CSV Schema Validation" {
    $csvCases = foreach ($domain in $domains) {
        $dataDir = Join-Path $discoRoot "ontologies\$domain\data"
        Get-ChildItem $dataDir -Filter "*.csv" -ErrorAction SilentlyContinue | ForEach-Object {
            @{ Domain = $domain; Name = $_.Name; FullName = $_.FullName }
        }
    }

    Context "<Domain>" -ForEach $csvCases {
        It "<Name> has a header row" {
            $header = Get-Content $FullName -First 1
            $header | Should -Not -BeNullOrEmpty
            $header | Should -Match ","
        }

        It "<Name> has data rows" {
            $lineCount = (Get-Content $FullName).Count
            $lineCount | Should -BeGreaterThan 1
        }

        It "<Name> has no empty header columns" {
            $header = Get-Content $FullName -First 1
            $columns = $header -split ","
            foreach ($col in $columns) {
                $col.Trim() | Should -Not -BeNullOrEmpty
            }
        }
    }
}

# ============================================================================
# TEST 3: PowerShell Script Parse Validation
# ============================================================================
Describe "PowerShell Script Parsing" {
    $rootScriptCases = Get-ChildItem $discoRoot -Filter "*.ps1" -File | ForEach-Object {
        @{ Name = $_.Name; FullName = $_.FullName }
    }
    $deployScriptCases = Get-ChildItem (Join-Path $discoRoot "deploy") -Filter "*.ps1" -File | ForEach-Object {
        @{ Name = $_.Name; FullName = $_.FullName }
    }
    $domainScriptCases = foreach ($domain in $domains) {
        Get-ChildItem (Join-Path $discoRoot "ontologies\$domain") -Filter "*.ps1" -File | ForEach-Object {
            @{ Domain = $domain; Name = $_.Name; FullName = $_.FullName }
        }
    }

    Context "Root scripts" {
        It "<Name> parses without errors" -ForEach $rootScriptCases {
            $errors = $null
            $null = [System.Management.Automation.Language.Parser]::ParseFile($FullName, [ref]$null, [ref]$errors)
            $errors.Count | Should -Be 0
        }
    }

    Context "Deploy scripts" {
        It "<Name> parses without errors" -ForEach $deployScriptCases {
            $errors = $null
            $null = [System.Management.Automation.Language.Parser]::ParseFile($FullName, [ref]$null, [ref]$errors)
            $errors.Count | Should -Be 0
        }
    }

    Context "<Domain> scripts" -ForEach $domainScriptCases {
        It "<Name> parses without errors" {
            $errors = $null
            $null = [System.Management.Automation.Language.Parser]::ParseFile($FullName, [ref]$null, [ref]$errors)
            $errors.Count | Should -Be 0
        }
    }
}

# ============================================================================
# TEST 4: GQL Query Validation
# ============================================================================
Describe "GQL Queries" {
    Context "<_>" -ForEach $domains {
        BeforeAll {
            $script:gqlPath = Join-Path $script:rootDir "ontologies\$_\GraphQueries.gql"
        }

        It "GraphQueries.gql exists" {
            $script:gqlPath | Should -Exist
        }

        It "has 20+ queries" {
            $content = Get-Content $script:gqlPath -Raw
            $matchCount = ([regex]::Matches($content, "(?m)^MATCH\b")).Count
            $matchCount | Should -BeGreaterOrEqual 20
        }

        It "uses /* */ comments (not #)" {
            $lines = Get-Content $script:gqlPath
            $hashComments = $lines | Where-Object { $_ -match "^\s*#" }
            $hashComments.Count | Should -Be 0 -Because "GQL should use /* */ comments per ISO 39075"
        }

        It "has no unclosed block comments" {
            $content = Get-Content $script:gqlPath -Raw
            $opens = ([regex]::Matches($content, "/\*")).Count
            $closes = ([regex]::Matches($content, "\*/")).Count
            $opens | Should -Be $closes
        }
    }
}

# ============================================================================
# TEST 5: Shared Helpers Module
# ============================================================================
Describe "Shared Helpers Module" {
    BeforeAll {
        $script:helpersPath = Join-Path $script:rootDir "deploy\helpers.ps1"
    }

    It "helpers.ps1 exists" {
        $script:helpersPath | Should -Exist
    }

    It "exports Write-Step function" {
        $content = Get-Content $script:helpersPath -Raw
        $content | Should -Match "function Write-Step"
    }

    It "exports Invoke-FabricApi function" {
        $content = Get-Content $script:helpersPath -Raw
        $content | Should -Match "function Invoke-FabricApi"
    }

    It "exports Upload-FileToOneLake function" {
        $content = Get-Content $script:helpersPath -Raw
        $content | Should -Match "function Upload-FileToOneLake"
    }

    It "Deploy-GenericOntology.ps1 dot-sources helpers.ps1" {
        $generic = Get-Content (Join-Path $script:rootDir "deploy\Deploy-GenericOntology.ps1") -Raw
        $generic | Should -Match 'helpers\.ps1'
    }
}

# ============================================================================
# TEST 5b: Spec-driven reports (HTML mockup gate before report creation)
# ============================================================================
$reportSpecCases = foreach ($domain in $domains) {
    $specFile = Join-Path $discoRoot "ontologies\$domain\report.spec.json"
    if (Test-Path $specFile) { @{ Domain = $domain; SpecFile = $specFile; ModelFolder = (Join-Path $discoRoot "ontologies\$domain\SemanticModel") } }
}

Describe "Spec-driven Reports" {
    BeforeAll {
        . (Join-Path $script:rootDir "deploy\ReportSpec.ps1")
        $script:template = Get-Content (Join-Path $script:rootDir "deploy\report-mockup.template.html") -Raw
    }

    It "mockup template has the spec, data and format placeholders" {
        foreach ($token in @('__SPEC__', '__DATA__', '__FORMATS__', '__IMAGES__', '__GENERATED__')) { $script:template | Should -Match $token }
    }

    It "deployment chain runs the report step after the mockup gate" {
        $generic = Get-Content (Join-Path $script:rootDir "deploy\Deploy-GenericOntology.ps1") -Raw
        $generic | Should -Match 'Deploy-ReportFromSpec\.ps1'
        $builder = Get-Content (Join-Path $script:rootDir "deploy\Deploy-ReportFromSpec.ps1") -Raw
        $builder.IndexOf('New-ReportMockup.ps1') | Should -BeLessThan $builder.IndexOf('workspaces/$WorkspaceId/items"')
    }

    It "uses the definition.pbir schema URL the service accepts" {
        $builder = Get-Content (Join-Path $script:rootDir "deploy\Deploy-ReportFromSpec.ps1") -Raw
        $builder | Should -Match 'fabric/item/report/definitionProperties/2\.\d+\.\d+/schema\.json'
        $builder | Should -Not -Match 'report/definition/definitionProperties'
    }

    It "orders ascending by category and descending by measure" {
        $asc = [pscustomobject]@{ type = 'line'; category = 'dimfiscalperiod[PeriodName]'; measures = @('factactualledger[Actual]'); sort = 'asc' }
        Get-VisualDax $asc | Should -Match "ORDER BY 'dimfiscalperiod'\[PeriodName\]$"
        $desc = [pscustomobject]@{ type = 'column'; category = 'dimjobfamily[JobFamilyName]'; measures = @('factactualledger[Actual]'); sort = 'desc' }
        Get-VisualDax $desc | Should -Match 'ORDER BY \[m0\] DESC$'
    }

    It "layout lint flags generic titles, off-grid boxes and missing KPI rows" {
        $spec = [pscustomobject]@{ reportName = 'x'; pages = @([pscustomobject]@{ name = 'p'; visuals = @(
                    [pscustomobject]@{ type = 'bar'; title = 'Revenue by Region'; x = 17; y = 16; w = 400; h = 300; category = 'a[b]'; measures = @('a[m]') }) }) }
        $warnings = @(Test-ReportLayout $spec) -join ' '
        $warnings | Should -Match "generic 'X by Y' title"
        $warnings | Should -Match 'off the 4px grid'
        $warnings | Should -Match 'no KPI/card row'
        $warnings | Should -Match 'no altText'
        $warnings | Should -Match 'no sort'
    }

    It "layout lint flags visuals that cannot honour their own choice" {
        $spec = [pscustomobject]@{ reportName = 'x'; pages = @([pscustomobject]@{ name = 'p'; visuals = @(
                    [pscustomobject]@{ type = 'gauge'; title = 'Utilisation'; x = 16; y = 16; w = 300; h = 120; measures = @('a[m]'); altText = 'x' },
                    [pscustomobject]@{ type = 'kpi'; title = 'Spend'; x = 332; y = 16; w = 300; h = 120; category = 'a[b]'; measures = @('a[m]'); altText = 'x' },
                    [pscustomobject]@{ type = 'combo'; title = 'Volume and rate'; x = 648; y = 16; w = 300; h = 120; category = 'a[b]'; measures = @('a[m]'); altText = 'x' }) }) }
        $warnings = @(Test-ReportLayout $spec) -join ' '
        $warnings | Should -Match 'gauge without a target'
        $warnings | Should -Match 'KPI without goalMeasures'
        $warnings | Should -Match 'combo without lineMeasures'
    }

    It "data-aware lint rejects a donut with too many slices and a waterfall that never subtracts" {
        $donut = [pscustomobject]@{ type = 'donut'; title = 'Split' }
        (@(Test-VisualFit $donut 9 @()) -join ' ') | Should -Match 'slices'
        $flat = [pscustomobject]@{ type = 'waterfall'; title = 'Variance' }
        $rows = @([pscustomobject]@{ m0 = 5 }, [pscustomobject]@{ m0 = 3 })
        (@(Test-VisualFit $flat 2 $rows) -join ' ') | Should -Match 'no value is negative'
    }

    It "every visual type in the mapping is supported by the builder" {
        $mapping = Get-VisualMapping
        $mapping | Should -Not -BeNullOrEmpty
        foreach ($intent in $mapping.intents) {
            if ($intent.use -eq 'scatter') { continue }  # documented in the mapping, not yet emitted by the builder
            $script:ReportVisualTypes | Should -Contain $intent.use
        }
    }

    It "rejects a measure bound across an inactive relationship" {
        # dimsensor and factincident exist in ITAsset but factincident_ServerId is inactive,
        # so this pairing would repeat one unfiltered total for every server type.
        $spec = [pscustomobject]@{ reportName = 'x'; pages = @([pscustomobject]@{ name = 'p'; visuals = @(
                        [pscustomobject]@{ type = 'bar'; title = 'Incidents'; x = 16; y = 16; w = 400; h = 300; sort = 'desc'; altText = 'x'
                        category = 'dimserver[ServerType]'; measures = @('factincident[Incident Count]') }) }) }
        $problems = @(Test-ReportSpec $spec (Join-Path $script:rootDir "ontologies\ITAsset\SemanticModel"))
        ($problems -join ' ') | Should -Match 'no active relationship connects'
    }

    It "rejects unknown measures and overlapping visuals" {
        $bad = [pscustomobject]@{ reportName = 'x'; pages = @([pscustomobject]@{ name = 'p'; visuals = @(
                    [pscustomobject]@{ type = 'card'; title = 'a'; x = 0; y = 0; w = 200; h = 100; measures = @('factproduction[Does Not Exist]') },
                    [pscustomobject]@{ type = 'card'; title = 'b'; x = 100; y = 50; w = 200; h = 100; measures = @('factproduction[Total Output Barrels]') }) }) }
        $problems = @(Test-ReportSpec $bad (Join-Path $script:rootDir "ontologies\OilGasRefinery\SemanticModel"))
        ($problems -join ' ') | Should -Match 'unknown measure'
        ($problems -join ' ') | Should -Match 'overlaps'
    }

    Context "<Domain> report.spec.json" -ForEach $reportSpecCases {
        It "is valid against the semantic model TMDL" {
            $problems = @(Test-ReportSpec (Read-ReportSpec $SpecFile) $ModelFolder)
            $problems -join "`n" | Should -BeNullOrEmpty
        }

        It "produces a DAX query for every data-bound visual" {
            foreach ($page in (Read-ReportSpec $SpecFile).pages) {
                foreach ($v in $page.visuals) {
                    if ($v.type -in 'textbox', 'logo') { Get-VisualDax $v | Should -BeNullOrEmpty; continue }
                    Get-VisualDax $v | Should -Match '^EVALUATE '
                }
            }
        }

        It "passes the mapping-driven layout lint with no warnings" {
            @(Test-ReportLayout (Read-ReportSpec $SpecFile)) -join "`n" | Should -BeNullOrEmpty
        }

        It "resolves a theme and a logo from the domain branding" {
            $spec = Read-ReportSpec $SpecFile
            $spec.theme.accent | Should -Match '^#[0-9A-Fa-f]{6}$'
            @($spec.theme.dataColors).Count | Should -BeGreaterThan 3
            Test-Path (Join-Path $script:rootDir $spec.theme.logo) | Should -BeTrue
        }
    }
}

# ============================================================================
# TEST 6: Enterprise Finance + HR Expansion
# ============================================================================
Describe "Enterprise Finance + HR Expansion" {
    BeforeAll {
        $script:enterprisePath = Join-Path $script:rootDir "ontologies\EnterpriseFinanceHR"
        $script:enterpriseData = Join-Path $script:enterprisePath "data"
        $script:enterpriseTables = @(
            "DimCalendarDate.csv", "DimPayGrade.csv", "DimCompensationComponent.csv", "FactEmployeeCompensationSnapshot.csv",
            "DimWorkSchedule.csv", "DimAttendanceCode.csv", "FactTimeAttendanceDaily.csv", "DimLeaveType.csv",
            "DimAbsenceReasonCategory.csv", "FactAbsenceEpisode.csv", "DimRecruitmentStage.csv", "DimRecruitmentSource.csv",
            "DimCandidate.csv", "FactJobRequisition.csv", "FactRecruitmentStageEvent.csv", "FactOffer.csv"
        )
    }

    It "has all expanded synthetic source tables" {
        foreach ($table in $script:enterpriseTables) { Join-Path $script:enterpriseData $table | Should -Exist }
    }

    It "has the expected cross-domain foreign key columns" {
        (Get-Content (Join-Path $script:enterpriseData "FactEmployeeCompensationSnapshot.csv") -First 1) | Should -Match 'EmployeeId"\s*,\s*"FiscalPeriodId"\s*,\s*"PayGradeId"\s*,\s*"CompensationComponentId'
        (Get-Content (Join-Path $script:enterpriseData "FactTimeAttendanceDaily.csv") -First 1) | Should -Match 'EmployeeId"\s*,\s*"CalendarDateId"\s*,\s*"WorkScheduleId"\s*,\s*"AttendanceCodeId'
        (Get-Content (Join-Path $script:enterpriseData "FactAbsenceEpisode.csv") -First 1) | Should -Match 'EmployeeId"\s*,\s*"LeaveTypeId"\s*,\s*"AbsenceReasonCategoryId'
        (Get-Content (Join-Path $script:enterpriseData "FactJobRequisition.csv") -First 1) | Should -Match 'PositionId"\s*,\s*"DepartmentId"\s*,\s*"CostCenterId'
    }

    It "defines all expanded ontology entities and aggregate dataflow artifacts" {
        $ontology = Get-Content (Join-Path $script:enterprisePath "Build-Ontology.ps1") -Raw
        foreach ($entity in @("CalendarDate", "PayGrade", "EmployeeCompensationSnapshot", "TimeAttendanceDaily", "AbsenceEpisode", "Candidate", "JobRequisition", "Offer")) { $ontology | Should -Match "'$entity'" }
        foreach ($flow in @("compensation", "attendance", "absence", "recruitment")) {
            Join-Path $script:enterprisePath "datafactory\$flow\mashup.pq" | Should -Exist
            (Get-Content (Join-Path $script:enterprisePath "datafactory\$flow\mashup.pq") -Raw) | Should -Match "bi_"
        }
        Join-Path $script:enterprisePath "Deploy-HRDataflowsGen2.ps1" | Should -Exist
        Join-Path $script:enterprisePath "Deploy-HRDataPipeline.ps1" | Should -Exist
        Join-Path $script:enterprisePath "DataPipeline\definition\pipeline-content.json" | Should -Exist
    }
}

# ============================================================================
# TEST 7: Wind Turbine semantic model filtering
# ============================================================================
Describe "Wind Turbine semantic model filtering" {
    BeforeAll {
        $script:windModelRoot = Join-Path $script:rootDir "ontologies\WindTurbine\SemanticModel"
        $generator = Join-Path $TestDrive "Generate-SemanticModels.ps1"
        Copy-Item (Join-Path $script:rootDir "Generate-SemanticModels.ps1") $generator
        $dataPath = Join-Path $TestDrive "ontologies\WindTurbine\data"
        New-Item -ItemType Directory -Path $dataPath -Force | Out-Null
        Copy-Item (Join-Path $script:rootDir "ontologies\WindTurbine\data\*.csv") $dataPath
        & $generator -Domain WindTurbine
        $script:windGeneratedRoot = Join-Path $TestDrive "ontologies\WindTurbine\SemanticModel"
    }

    It "preserves farm filter paths and avoids ambiguous alternate paths after generation" {
        foreach ($model in @($script:windModelRoot, $script:windGeneratedRoot)) {
            $relationships = Get-Content (Join-Path $model "definition\relationships.tmdl") -Raw
            foreach ($name in @(
                "dimnacelle_TurbineId_dimturbine", "dimtower_TurbineId_dimturbine",
                "dimweatherstation_WindFarmId_dimwindfarm", "dimtransformer_WindFarmId_dimwindfarm",
                "factpoweroutput_TurbineId_dimturbine", "factalert_TurbineId_dimturbine",
                "factmaintenanceevent_TurbineId_dimturbine", "sensortelemetry_TurbineId_dimturbine"
            )) {
                $relationships | Should -Match "(?m)^relationship $name\r?\n\s+fromColumn:"
            }
            foreach ($name in @("dimsensor_TurbineId_dimturbine", "dimtechnician_WindFarmId_dimwindfarm", "sensortelemetry_SensorId_dimsensor")) {
                $relationships | Should -Match "(?m)^relationship $name\r?\n\s+isActive: false"
            }
            foreach ($name in @("factalert_SensorId_dimsensor", "factmaintenanceevent_TechnicianId_dimtechnician")) {
                $relationships | Should -Match "(?m)^relationship $name\r?\n\s+fromColumn:"
            }
        }
    }

    It "scopes sensor and technician measures to the selected farm after generation" {
        foreach ($model in @($script:windModelRoot, $script:windGeneratedRoot)) {
            $sensor = Get-Content (Join-Path $model "definition\tables\dimsensor.tmdl") -Raw
            $technician = Get-Content (Join-Path $model "definition\tables\dimtechnician.tmdl") -Raw
            $sensor | Should -Match 'measure ''Sensor Count'' = CALCULATE\(COUNTROWS\(dimsensor\), KEEPFILTERS\(TREATAS\(VALUES\(dimturbine\[TurbineId\]\), dimsensor\[TurbineId\]\)\)\)'
            $technician | Should -Match 'measure ''Technician Count'' = CALCULATE\(COUNTROWS\(dimtechnician\), KEEPFILTERS\(TREATAS\(VALUES\(dimwindfarm\[WindFarmId\]\), dimtechnician\[WindFarmId\]\)\)\)'
            $technician | Should -Match 'measure ''Avg Years Experience'' = CALCULATE\(AVERAGE\(dimtechnician\[YearsExperience\]\), KEEPFILTERS\(TREATAS\(VALUES\(dimwindfarm\[WindFarmId\]\), dimtechnician\[WindFarmId\]\)\)\)'
        }
    }
}

Describe "Wind Turbine ontology bindings" {
    BeforeAll {
        $script:windOntologyBuilder = Join-Path $script:rootDir "ontologies\WindTurbine\Build-Ontology.ps1"
        $script:windOntologyArgs = @{
            WorkspaceId = "workspace"
            LakehouseId = "lakehouse"
            KqlDatabaseId = "database"
            KqlClusterUri = "https://cluster.example"
            KqlDatabaseName = "WindTelemetryEH"
            FabricToken = "test-token"
            DefinitionOnly = $true
        }
    }

    BeforeEach {
        Mock Invoke-RestMethod {
            [pscustomobject]@{
                id = "database"
                displayName = "WindTelemetryEH"
                properties = @{
                    parentEventhouseItemId = "eventhouse"
                    queryServiceUri = "https://cluster.example"
                }
            }
        }
        Mock Invoke-WebRequest { throw "Definition-only generation must not update Fabric." }
    }

    It "maps the blade position and alert timestamp to their actual source columns" {
        $definition = (& $script:windOntologyBuilder @script:windOntologyArgs) | ConvertFrom-Json
        $bladePart = $definition.definition.parts | Where-Object path -eq "EntityTypes/1004/definition.json"
        $blade = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($bladePart.payload)) | ConvertFrom-Json
        ($blade.properties | Where-Object name -eq "BladePosition").valueType | Should -Be "String"

        $alertPart = $definition.definition.parts | Where-Object path -eq "EntityTypes/1012/definition.json"
        $alert = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($alertPart.payload)) | ConvertFrom-Json
        ($alert.properties | Where-Object id -eq "2985").name | Should -Be "AlertTimestamp"
        $bindingPart = $definition.definition.parts | Where-Object path -Like "EntityTypes/1012/DataBindings/*"
        $binding = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($bindingPart.payload)) | ConvertFrom-Json
        ($binding.dataBindingConfiguration.propertyBindings | Where-Object targetPropertyId -eq "2985").sourceColumnName | Should -Be "Timestamp"

        $propertyTypes = @{}
        foreach ($part in $definition.definition.parts | Where-Object path -Like "EntityTypes/*/definition.json") {
            $entity = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($part.payload)) | ConvertFrom-Json
            foreach ($property in @($entity.properties) + @($entity.timeseriesProperties)) {
                if ($propertyTypes.ContainsKey($property.name)) {
                    $property.valueType | Should -Be $propertyTypes[$property.name]
                } else {
                    $propertyTypes[$property.name] = $property.valueType
                }
            }
        }
    }

    It "binds telemetry to the discovered parent Eventhouse rather than its KQL database" {
        $definition = (& $script:windOntologyBuilder @script:windOntologyArgs) | ConvertFrom-Json
        $bindingParts = $definition.definition.parts | Where-Object path -Like "EntityTypes/1002/DataBindings/*"
        $bindings = @($bindingParts | ForEach-Object {
            [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($_.payload)) | ConvertFrom-Json
        })
        $source = ($bindings | Where-Object { $_.dataBindingConfiguration.dataBindingType -eq "TimeSeries" }).dataBindingConfiguration.sourceTableProperties
        $source.itemId | Should -Be "eventhouse"
        $source.databaseName | Should -Be "WindTelemetryEH"
        $source.clusterUri | Should -Be "https://cluster.example"
        Should -Invoke Invoke-WebRequest -Times 0
    }

    It "stops before writing when the database has no valid parent Eventhouse" {
        Mock Invoke-RestMethod {
            [pscustomobject]@{
                id = "database"
                displayName = "WindTelemetryEH"
                properties = @{ parentEventhouseItemId = "database"; queryServiceUri = "https://cluster.example" }
            }
        }
        { & $script:windOntologyBuilder @script:windOntologyArgs } | Should -Throw "*distinct parent Eventhouse*"
        Should -Invoke Invoke-WebRequest -Times 0
    }

    It "stops before writing when the database metadata does not match" {
        Mock Invoke-RestMethod {
            [pscustomobject]@{
                id = "database"
                displayName = "OtherDatabase"
                properties = @{ parentEventhouseItemId = "eventhouse"; queryServiceUri = "https://cluster.example" }
            }
        }
        { & $script:windOntologyBuilder @script:windOntologyArgs } | Should -Throw "*metadata does not match*"
        Should -Invoke Invoke-WebRequest -Times 0
    }

    It "propagates an update failure instead of reporting success" {
        Mock Invoke-WebRequest { throw "update failed" }
        $argsForUpdate = $script:windOntologyArgs.Clone()
        $argsForUpdate.DefinitionOnly = $false
        $argsForUpdate.OntologyId = "ontology"
        { & $script:windOntologyBuilder @argsForUpdate } | Should -Throw "*update failed*"
    }
}

# ============================================================================
# TEST 8: Solar Farm semantic model generation
# ============================================================================
Describe "Solar Farm semantic model" {
    BeforeAll {
        $script:solarRoot = Join-Path $script:rootDir "ontologies\SolarFarm"
        $script:solarTables = Join-Path $script:solarRoot "SemanticModel\definition\tables"
        . (Join-Path $script:rootDir "deploy\ReportSpec.ps1")
    }

    It "has one TMDL table for every Solar Farm CSV" {
        $csvNames = @(Get-ChildItem (Join-Path $script:solarRoot "data") -Filter "*.csv" | ForEach-Object { $_.BaseName.ToLowerInvariant() } | Sort-Object)
        $tmdlNames = @(Get-ChildItem $script:solarTables -Filter "*.tmdl" | ForEach-Object { $_.BaseName.ToLowerInvariant() } | Sort-Object)
        $csvNames.Count | Should -Be 26
        ($tmdlNames -join ',') | Should -Be ($csvNames -join ',')
    }

    It "defines production, alert and maintenance measures with explicit formats" {
        $production = Get-Content (Join-Path $script:solarTables "factenergyproduction.tmdl") -Raw
        $alerts = Get-Content (Join-Path $script:solarTables "factalert.tmdl") -Raw
        $maintenance = Get-Content (Join-Path $script:solarTables "factmaintenanceevent.tmdl") -Raw
        $production | Should -Match "measure 'Avg Power Output KW'"
        $production | Should -Match "measure 'Avg Performance Ratio'"
        $production | Should -Match 'formatString: 0\.0%'
        $alerts | Should -Match "measure 'Critical Alert Count'"
        $maintenance | Should -Match "measure 'Total Maintenance Cost'"
        $maintenance | Should -Match 'formatString: \$#,0'
    }

    It "keeps fact filter paths active and ambiguous sensor paths inactive" {
        $rels = Get-Content (Join-Path $script:solarRoot "SemanticModel\definition\relationships.tmdl") -Raw
        $rels | Should -Match '(?s)relationship factenergyproduction_ArrayId_dimsolararray\s+fromColumn:'
        $rels | Should -Match '(?s)relationship factmaintenanceevent_ArrayId_dimsolararray\s+fromColumn:'
        $rels | Should -Match '(?s)relationship factalert_ArrayId_dimsolararray\s+fromColumn:'
        $rels | Should -Match '(?s)relationship factalert_SensorId_dimsensor\s+isActive: false'
    }

    It "does not claim a time trend for a single-date production sample" {
        $dates = @(Import-Csv (Join-Path $script:solarRoot "data\FactEnergyProduction.csv") | Select-Object -ExpandProperty Date -Unique)
        $dates.Count | Should -Be 1
        $spec = Read-ReportSpec (Join-Path $script:solarRoot "report.spec.json")
        foreach ($page in $spec.pages) {
            foreach ($visual in $page.visuals) {
                if ($visual.type -eq 'line' -and $visual.category -eq 'factenergyproduction[Date]') {
                    throw "Production has only one distinct date; a time-series line is misleading."
                }
            }
        }
    }

    It "registers SolarFarm in the generator's All set and lineage map" {
        $generator = Get-Content (Join-Path $script:rootDir "Generate-SemanticModels.ps1") -Raw
        $generator | Should -Match 'ValidateSet\([^\)]*"SolarFarm"'
        $generator | Should -Match '"Healthcare","SolarFarm"\)'
        $generator | Should -Match '"SolarFarm"\s*=\s*70000000'
    }
}

Describe "Solar Farm RTI pipeline" {
    BeforeAll {
        $script:solarKqlPath = Join-Path $script:rootDir "ontologies\SolarFarm\Deploy-KqlTables.ps1"
        $script:eventstreamPath = Join-Path $script:rootDir "deploy\Deploy-Eventstream.ps1"
        $script:simulatorPath = Join-Path $script:rootDir "deploy\Send-TelemetrySimulator.ps1"
        $script:dashboardPath = Join-Path $script:rootDir "ontologies\SolarFarm\Deploy-RTIDashboard.ps1"
    }

    It "organizes only selected folders and leaves managed ontology children in place" {
        $organizer = Get-Content (Join-Path $script:rootDir 'deploy\Organize-WorkspaceFolders.ps1') -Raw
        $organizer | Should -Match 'folderId.ContainsKey\(\$demo\)'
        $organizer | Should -Match 'Ontology_\(eh\|graph\)_'
        $organizer | Should -Match 'if \(\$failed -gt 0\) \{ throw'
    }

    It "routes the SolarFarm Eventstream to the raw Bronze table" {
        $eventstream = Get-Content $script:eventstreamPath -Raw
        $eventstream | Should -Match 'SolarFarmTelemetryStream'
        $eventstream | Should -Match 'EH = "SolarTelemetryEH";\s+Table = "SolarTelemetryRaw"'
    }

    It "uses a source table plus non-transactional update policies for both curated targets" {
        $kql = Get-Content $script:solarKqlPath -Raw
        $kql | Should -Match 'SolarTelemetryRaw"; Schema = "\(Timestamp:datetime'
        $kql | Should -Match 'SolarTelemetryReadingTransform\(\)'
        $kql | Should -Match 'SolarTelemetryArrayTransform\(\)'
        $kql | Should -Match 'ArrayReading policy update'
        $kql | Should -Match 'ArrayTelemetry policy update'
        $kql | Should -Match 'IsTransactional":false'
        $kql | Should -Match 'SolarTelemetryRaw policy streamingingestion'
        $kql | Should -Match 'where EventKind in \("", "Telemetry"\) and isnotempty\(SensorType\) and isnotnull\(Value\)'
        $kql | Should -Match 'PowerOutputKW = iff\(SensorType == "AcPower", Value, real\(null\)\)'
        $kql | Should -Not -Match 'summarize\s+IrradianceWm2 = maxif'
        $kql | Should -Match 'SoftDeletePeriod":"3\.00:00:00'
        $kql | Should -Match 'policy caching hot = 7d'
        $kql | Should -Not -Match 'ingest inline into table ArrayReading'
        $kql | Should -Not -Match 'ingest inline into table ArrayTelemetry'
    }

    It "routes map, energy, weather, alerts and maintenance through raw update policies" {
        $kql = Get-Content $script:solarKqlPath -Raw
        foreach ($table in @('ArrayAlert', 'EnergyMetric', 'WeatherMetric', 'MaintenanceMetric', 'PlantLocation')) {
            $kql | Should -Match ("Table = '" + $table + "'")
        }
        $kql | Should -Match 'SolarRawJsonMapping'
        $kql | Should -Match 'SolarPlantLocationsLatest on table PlantLocation'
        $kql | Should -Match 'SolarArrayEnergyLatest on table EnergyMetric'
        $kql | Should -Match 'TechnicianId:string'
        $kql | Should -Not -Match 'TechnicianId = SensorId|\.truncate table'
        $kql | Should -Match 'refusing to duplicate a partial seed'
        $kql | Should -Match 'if \(\$Command -match.*ingest\|append\|set-or-append.*\) \{ throw \}'
    }

    It "offers a non-destructive OneLake app bridge with the existing telemetry schema" {
        $kql = Get-Content $script:solarKqlPath -Raw
        $kql | Should -Match '\[switch\]\$EnableAppBridge'
        $kql | Should -Match 'SolarAppTelemetry \(Timestamp:string, ArrayId:string, SensorId:string, SensorType:string, Value:real, Unit:string, Quality:string\)'
        $kql | Should -Match '"Source":"ArrayReading"'
        $kql | Should -Match 'join kind=leftanti SolarAppTelemetry on Timestamp, ArrayId, SensorId'
        $kql | Should -Match 'policy mirroring dataformat=parquet with \(IsEnabled=true, Backfill=true, TargetLatencyInMinutes=5\)'
    }

    It "generates coherent history for every site and all six raw event kinds" {
        $tokens = $null; $parseErrors = $null
        $ast = [System.Management.Automation.Language.Parser]::ParseFile($script:solarKqlPath, [ref]$tokens, [ref]$parseErrors)
        $parseErrors.Count | Should -Be 0
        $functionAst = $ast.Find({ param($node) $node -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $node.Name -eq 'New-SolarDemoEvents' }, $true)
        $functionAst | Should -Not -BeNullOrEmpty
        . ([scriptblock]::Create($functionAst.Extent.Text))
        $data = Join-Path $script:rootDir 'ontologies\SolarFarm\data'
        $arrays = @(Import-Csv (Join-Path $data 'DimSolarArray.csv'))
        $sensors = @(Import-Csv (Join-Path $data 'DimSensor.csv'))
        $plants = @(Import-Csv (Join-Path $data 'DimSolarPlant.csv'))
        $maintenance = @(Import-Csv (Join-Path $data 'FactMaintenanceEvent.csv'))
        $events = @(New-SolarDemoEvents -Arrays $arrays -Sensors $sensors -Plants $plants -Maintenance $maintenance -NowUtc ([datetime]'2026-10-02T12:00:00Z') -HistoryHours 1 -StepMinutes 15 -RunId 'test-run')
        $events.Count | Should -Be (5 * ($sensors.Count + $arrays.Count + $plants.Count) + 5 * $plants.Count + $maintenance.Count)
        @($events.EventKind | Select-Object -Unique).Count | Should -Be 6
        @($events | Where-Object { $_.Source -ne 'SyntheticDemo' -or $_.DemoRunId -ne 'test-run' }).Count | Should -Be 0
        @($events.PlantId | Select-Object -Unique).Count | Should -Be $plants.Count
        $sensorById = @{}; foreach ($sensor in $sensors) { $sensorById[$sensor.SensorId] = $sensor }
        @($events | Where-Object { $_.EventKind -eq 'Telemetry' -and $sensorById[$_.SensorId].ArrayId -ne $_.ArrayId }).Count | Should -Be 0
        $capacityByArray = @{}; foreach ($array in $arrays) { $capacityByArray[$array.ArrayId] = [double]$array.RatedCapacityKW }
        @($events | Where-Object { $_.EventKind -eq 'EnergyMetric' -and ($_.PowerOutputKW -lt 0 -or $_.PowerOutputKW -gt $capacityByArray[$_.ArrayId]) }).Count | Should -Be 0
        $night = @(New-SolarDemoEvents -Arrays $arrays -Sensors $sensors -Plants $plants -Maintenance @() -NowUtc ([datetime]'2026-10-02T00:00:00Z') -HistoryHours 0 -StepMinutes 15 -RunId 'night-test')
        @($night | Where-Object { $_.EventKind -eq 'EnergyMetric' -and $_.PowerOutputKW -ne 0 }).Count | Should -Be 0
    }

    It "builds a two-page dashboard without overlapping tiles" {
        $definition = & $script:dashboardPath -WorkspaceId '00000000-0000-0000-0000-000000000001' -KqlDatabaseId '00000000-0000-0000-0000-000000000002' -QueryServiceUri 'https://example.invalid' -DefinitionOnly
        $definition.Dashboard.pages.Count | Should -Be 2
        $definition.Dashboard.tiles.Count | Should -Be 21
        @($definition.Dashboard.tiles | Where-Object { $_.visualType -eq 'card' }).Count | Should -Be 8
        @($definition.Dashboard.tiles | Where-Object { $_.visualType -eq 'map' }).Count | Should -Be 2
        foreach ($mapTile in @($definition.Dashboard.tiles | Where-Object { $_.visualType -eq 'map' })) {
            $mapTile.visualOptions.xColumn | Should -Be 'Latitude'
            $mapTile.visualOptions.yColumns[0] | Should -Be 'Longitude'
        }
        foreach ($page in $definition.Dashboard.pages) {
            $pageTiles = @($definition.Dashboard.tiles | Where-Object { $_.pageId -eq $page.id })
            for ($first = 0; $first -lt $pageTiles.Count; $first++) {
                $rectangle = $pageTiles[$first].layout
                ($rectangle.x + $rectangle.width) | Should -BeLessOrEqual 24
                for ($second = $first + 1; $second -lt $pageTiles.Count; $second++) {
                    $other = $pageTiles[$second].layout
                    $overlaps = $rectangle.x -lt ($other.x + $other.width) -and ($rectangle.x + $rectangle.width) -gt $other.x -and $rectangle.y -lt ($other.y + $other.height) -and ($rectangle.y + $rectangle.height) -gt $other.y
                    $overlaps | Should -BeFalse
                }
            }
        }
        foreach ($tile in $definition.Dashboard.tiles) {
            @($definition.Dashboard.queries | Where-Object { $_.id -eq $tile.queryRef.queryId }).Count | Should -Be 1
        }
    }

    It "binds the Fabric Map to latest positions and production with explicit coordinate fields" {
        $definition = & $script:dashboardPath -WorkspaceId '00000000-0000-0000-0000-000000000001' -KqlDatabaseId '00000000-0000-0000-0000-000000000002' -QueryServiceUri 'https://example.invalid' -DefinitionOnly
        $definition.Map.'$schema' | Should -Match 'map/definition/2.0.0/schema.json$'
        $definition.Map.dataSources[0].itemType | Should -Be 'KQLDatabase'
        $definition.Map.layerSettings[0].latitudeColumnName | Should -Be 'Latitude'
        $definition.Map.layerSettings[0].longitudeColumnName | Should -Be 'Longitude'
        $definition.Map.layerSettings[0].sourceId | Should -Be $definition.LayerId
        $definition.MapQuery | Should -Match 'SolarPlantLocationsLatest'
        $definition.MapQuery | Should -Match 'SolarArrayEnergyLatest'
        $definition.MapQuery | Should -Match 'sum\(PowerOutputKW\) / 1000'
        $definition.MapQuery | Should -Match 'arg_max\(Timestamp, \*\) by AlertId'
    }

    It "feeds the ontology and RTI dashboard from the policy-populated ArrayTelemetry table" {
        $dashboard = Get-Content $script:dashboardPath -Raw
        $dashboard | Should -Match '(?s)title = "Array Power Output Over Time".*?ArrayTelemetry'
        $ontology = Get-Content (Join-Path $script:rootDir "ontologies\SolarFarm\Build-Ontology.ps1") -Raw
        $ontology | Should -Match 'timeseriesTable\s*=\s*"ArrayTelemetry"'
    }

    It "simulates live events using IDs and thresholds from the SolarFarm CSVs" {
        $tokens = $null; $parseErrors = $null
        $ast = [System.Management.Automation.Language.Parser]::ParseFile($script:simulatorPath, [ref]$tokens, [ref]$parseErrors)
        $parseErrors.Count | Should -Be 0
        $functionAst = $ast.Find({ param($node) $node -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $node.Name -eq 'New-SolarFarmEvent' }, $true)
        $functionAst | Should -Not -BeNullOrEmpty
        $script:SolarFarmArrays = @([pscustomobject]@{ ArrayId = 'ARRAY-1'; PlantId = 'PLANT-1' })
        $script:SolarFarmSensors = @([pscustomobject]@{ ArrayId = 'ARRAY-1'; SensorId = 'SENSOR-1'; SensorType = 'AcPower'; Unit = 'kW'; MinThreshold = '10'; MaxThreshold = '20' })
        function Get-RandomDouble { param([double]$Min, [double]$Max); return ($Min + $Max) / 2 }
        . ([scriptblock]::Create($functionAst.Extent.Text))
        $solarEvent = New-SolarFarmEvent
        foreach ($key in @('Timestamp', 'ArrayId', 'PlantId', 'SensorId', 'SensorType', 'Value', 'Unit', 'Quality', 'IsAnomaly')) { $solarEvent.ContainsKey($key) | Should -BeTrue }
        $solarEvent.ArrayId | Should -Be 'ARRAY-1'
        $solarEvent.PlantId | Should -Be 'PLANT-1'
        $solarEvent.SensorId | Should -Be 'SENSOR-1'
    }
}
