<#
.SYNOPSIS
  One-time per environment, after the Infrastructure workflow has created it:
    1. SQL: creates the source schema, gives Data Factory access, seeds sample members (not prod)
    2. Databricks Unity Catalog: storage credential, external locations, catalog, schemas, grants
    3. Databricks: registers the Data Factory identity so it can start the daily job
    4. Storage: creates the vendor-drop/claims folder
    5. GitHub: sets the environment variables DATABRICKS_HOST and ADF_PRINCIPAL_APP_ID

.EXAMPLE
  ./scripts/setup/2_configure_environment.ps1 -Env dev -GitHubRepo "my-user/claimsight"

  Needs: az (Owner), gh, databricks CLI, sqlcmd (go version: winget install sqlcmd).
#>
param(
    [Parameter(Mandatory = $true)] [ValidateSet('dev', 'test', 'prod')] [string] $Env,
    [Parameter(Mandatory = $true)] [string] $GitHubRepo,
    [string] $Suffix = '2026'
)
$ErrorActionPreference = 'Stop'
$root = Resolve-Path (Join-Path $PSScriptRoot '..\..')

function Invoke-Tool {
    param([string] $Exe, [string[]] $Arguments, [switch] $AllowFail)
    # CLIs print notices on stderr; Windows PowerShell would turn those into errors, so judge by exit code.
    $ErrorActionPreference = 'Continue'
    $all = & $Exe @Arguments 2>&1
    $out = $all | Where-Object { $_ -isnot [System.Management.Automation.ErrorRecord] }
    if ($LASTEXITCODE -ne 0 -and -not $AllowFail) {
        $all | Where-Object { $_ -is [System.Management.Automation.ErrorRecord] } | ForEach-Object { Write-Host "  $_" }
        throw "$Exe $($Arguments -join ' ') failed"
    }
    return $out
}

# The Go version of sqlcmd supports Azure CLI sign-in; the old ODBC one (often first on PATH) does not.
$sqlcmd = 'C:\Program Files\SqlCmd\sqlcmd.exe'
if (-not (Test-Path $sqlcmd)) { throw "Install the Go sqlcmd first: winget install Microsoft.Sqlcmd" }

$rg = "rg-claimsight-$Env"
$adf = "adf-claimsight-$Env-$Suffix"
$storage = "stclaimsight$Env$Suffix"
$sqlServer = "sqlcs-$Env-$Suffix"
$catalog = "claimsight_$Env"

Write-Host "== Reading environment $Env" -ForegroundColor Cyan
$dbwUrl = 'https://' + (Invoke-Tool az @('resource', 'show', '-g', $rg, '-n', "dbw-claimsight-$Env",
    '--resource-type', 'Microsoft.Databricks/workspaces', '--query', 'properties.workspaceUrl', '-o', 'tsv'))
$connectorId = Invoke-Tool az @('resource', 'show', '-g', $rg, '-n', "ac-claimsight-$Env",
    '--resource-type', 'Microsoft.Databricks/accessConnectors', '--query', 'id', '-o', 'tsv')
$adfPrincipal = Invoke-Tool az @('resource', 'show', '-g', $rg, '-n', $adf,
    '--resource-type', 'Microsoft.DataFactory/factories', '--query', 'identity.principalId', '-o', 'tsv')
$adfAppId = Invoke-Tool az @('ad', 'sp', 'show', '--id', $adfPrincipal, '--query', 'appId', '-o', 'tsv')
$ciAppId = Invoke-Tool gh @('variable', 'get', 'AZURE_CLIENT_ID', '--repo', $GitHubRepo)
Write-Host "Databricks: $dbwUrl"
Write-Host "ADF identity app id: $adfAppId"

# ------------------------------------------------------------------ 1. SQL
Write-Host "== SQL source database" -ForegroundColor Cyan
$myIp = (Invoke-RestMethod -Uri 'https://api.ipify.org').Trim()
Invoke-Tool az @('sql', 'server', 'firewall-rule', 'create', '-g', $rg, '-s', $sqlServer, '-n', 'setup-script',
    '--start-ip-address', $myIp, '--end-ip-address', $myIp, '-o', 'none') | Out-Null
try {
    $sqlArgs = @('-S', "$sqlServer.database.windows.net", '-d', 'sqldb-claimsight-source',
        '--authentication-method', 'ActiveDirectoryAzCli', '-b')
    Invoke-Tool $sqlcmd ($sqlArgs + @('-i', "$root\sql\01_source_schema.sql")) | Out-Null
    Invoke-Tool $sqlcmd ($sqlArgs + @('-v', "AdfName=$adf", '-i', "$root\sql\02_grant_adf_access.sql")) | Out-Null
    if ($Env -ne 'prod') { Invoke-Tool $sqlcmd ($sqlArgs + @('-i', "$root\sql\03_seed_members.sql")) | Out-Null }
    Write-Host "  schema, ADF access" $(if ($Env -ne 'prod') { "and sample members" })
}
finally {
    Invoke-Tool az @('sql', 'server', 'firewall-rule', 'delete', '-g', $rg, '-s', $sqlServer, '-n', 'setup-script') | Out-Null
}

# ------------------------------------------------------------------ 2-3. Databricks
Write-Host "== Databricks Unity Catalog" -ForegroundColor Cyan
$tmp = Join-Path ([IO.Path]::GetTempPath()) "claimsight-$Env"
New-Item -ItemType Directory -Force $tmp | Out-Null
# Use a private CLI config that only knows this workspace. Setting DATABRICKS_HOST is not enough:
# a "default_profile" in ~/.databrickscfg would win and send commands to a different workspace.
$dbCfg = Join-Path $tmp 'databrickscfg'
"[claimsight]`nhost = $dbwUrl`nauth_type = azure-cli`n" | Set-Content $dbCfg -Encoding ascii
$env:DATABRICKS_CONFIG_FILE = $dbCfg
$env:DATABRICKS_CONFIG_PROFILE = 'claimsight'
$me = Invoke-Tool databricks @('current-user', 'me', '-o', 'json') | Out-String | ConvertFrom-Json
Write-Host "  connected to $dbwUrl as $($me.userName)"

$credName = "cred_claimsight_$Env"
$credFile = Join-Path $tmp 'cred.json'
@{ name = $credName; azure_managed_identity = @{ access_connector_id = $connectorId };
   comment = "ClaimSight $Env data lake" } | ConvertTo-Json | Set-Content $credFile -Encoding ascii
Invoke-Tool databricks @('storage-credentials', 'create', '--json', "@$credFile") -AllowFail | Out-Null

foreach ($container in @('landing', 'lake')) {
    Invoke-Tool databricks @('external-locations', 'create', "loc_claimsight_${Env}_$container",
        "abfss://$container@$storage.dfs.core.windows.net/", $credName) -AllowFail | Out-Null
    Write-Host "  external location: $container"
}
Invoke-Tool databricks @('catalogs', 'create', $catalog,
    '--storage-root', "abfss://lake@$storage.dfs.core.windows.net/$catalog") -AllowFail | Out-Null
foreach ($schema in @('bronze', 'silver', 'gold', 'ops')) {
    Invoke-Tool databricks @('schemas', 'create', $schema, $catalog) -AllowFail | Out-Null
}
Write-Host "  catalog $catalog with schemas bronze, silver, gold, ops"

# The CI service principal deploys and runs the jobs, so jobs run as it.
Invoke-Tool databricks @('service-principals', 'create', '--application-id', $ciAppId,
    '--display-name', 'sp-claimsight-github') -AllowFail | Out-Null
Invoke-Tool databricks @('service-principals', 'create', '--application-id', $adfAppId,
    '--display-name', $adf) -AllowFail | Out-Null
# Without the workspace-access entitlement the principals get 403 on the Jobs API.
$entFile = Join-Path $tmp 'entitlement.json'
'{"schemas":["urn:ietf:params:scim:api:messages:2.0:PatchOp"],"Operations":[{"op":"add","path":"entitlements","value":[{"value":"workspace-access"}]}]}' |
    Set-Content $entFile -Encoding ascii
$sps = Invoke-Tool databricks @('service-principals', 'list', '-o', 'json') | Out-String | ConvertFrom-Json
foreach ($sp in $sps | Where-Object { $_.applicationId -in @($ciAppId, $adfAppId) }) {
    Invoke-Tool databricks @('service-principals', 'patch', $sp.id, '--json', "@$entFile") | Out-Null
}
Write-Host "  workspace service principals: CI and $adf (workspace-access)"

$grantFile = Join-Path $tmp 'grant.json'
@{ changes = @(@{ principal = $ciAppId; add = @('ALL_PRIVILEGES') }) } | ConvertTo-Json -Depth 5 |
    Set-Content $grantFile -Encoding ascii
Invoke-Tool databricks @('grants', 'update', 'catalog', $catalog, '--json', "@$grantFile") | Out-Null
$filesGrant = Join-Path $tmp 'files.json'
@{ changes = @(@{ principal = $ciAppId; add = @('READ_FILES', 'WRITE_FILES') }) } | ConvertTo-Json -Depth 5 |
    Set-Content $filesGrant -Encoding ascii
Invoke-Tool databricks @('grants', 'update', 'external-location', "loc_claimsight_${Env}_landing", '--json', "@$filesGrant") | Out-Null
if ($Env -eq 'test') {
    # The integration test drops and recreates these schemas, so in test only CI must be able to manage them.
    $manageFile = Join-Path $tmp 'manage.json'
    @{ changes = @(@{ principal = $ciAppId; add = @('MANAGE') }) } | ConvertTo-Json -Depth 5 |
        Set-Content $manageFile -Encoding ascii
    foreach ($schema in @('bronze', 'silver', 'gold', 'ops')) {
        Invoke-Tool databricks @('grants', 'update', 'schema', "$catalog.$schema", '--json', "@$manageFile") | Out-Null
    }
}
Write-Host "  grants for the CI principal"
Remove-Item Env:DATABRICKS_CONFIG_FILE, Env:DATABRICKS_CONFIG_PROFILE
Remove-Item -Recurse -Force $tmp

# ------------------------------------------------------------------ 4. storage folder
Write-Host "== Storage" -ForegroundColor Cyan
Invoke-Tool az @('storage', 'fs', 'directory', 'create', '-f', 'vendor-drop', '-n', 'claims',
    '--account-name', $storage, '--auth-mode', 'login', '-o', 'none') -AllowFail | Out-Null
Write-Host "  vendor-drop/claims"

# ------------------------------------------------------------------ 5. GitHub
Write-Host "== GitHub environment variables ($Env)" -ForegroundColor Cyan
Invoke-Tool gh @('variable', 'set', 'DATABRICKS_HOST', '--env', $Env, '--body', $dbwUrl, '--repo', $GitHubRepo) | Out-Null
Invoke-Tool gh @('variable', 'set', 'ADF_PRINCIPAL_APP_ID', '--env', $Env, '--body', $adfAppId, '--repo', $GitHubRepo) | Out-Null
Write-Host "  DATABRICKS_HOST, ADF_PRINCIPAL_APP_ID"

Write-Host ""
Write-Host "Environment $Env is ready. Run the 'Release' workflow to deploy the pipelines." -ForegroundColor Green
