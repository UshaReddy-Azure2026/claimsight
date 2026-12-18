<#
.SYNOPSIS
  One-time: lets GitHub Actions deploy to your Azure subscription without any stored secret.

  Creates:
    - Entra app "sp-claimsight-github" + service principal
    - Federated credentials trusting this repo's dev/test/prod environments and pull requests (OIDC)
    - Contributor + Role Based Access Control Administrator on the subscription
    - GitHub environments dev, test, prod (prod requires your approval)
    - GitHub repository variables the workflows read

.EXAMPLE
  ./scripts/setup/1_bootstrap_github_azure.ps1 -GitHubRepo "my-user/claimsight" -AlertEmail "me@example.com"

  Needs: az (signed in as subscription Owner) and gh (signed in to GitHub).
#>
param(
    [Parameter(Mandatory = $true)] [string] $GitHubRepo,
    [Parameter(Mandatory = $true)] [string] $AlertEmail
)
$ErrorActionPreference = 'Stop'

function Invoke-Tool {
    param([string] $Exe, [string[]] $Arguments)
    # CLIs print notices on stderr; Windows PowerShell would turn those into errors, so judge by exit code.
    $ErrorActionPreference = 'Continue'
    $all = & $Exe @Arguments 2>&1
    $out = $all | Where-Object { $_ -isnot [System.Management.Automation.ErrorRecord] }
    if ($LASTEXITCODE -ne 0) {
        $all | Where-Object { $_ -is [System.Management.Automation.ErrorRecord] } | ForEach-Object { Write-Host "  $_" }
        throw "$Exe $($Arguments -join ' ') failed"
    }
    return $out
}

$tmp = Join-Path ([IO.Path]::GetTempPath()) "claimsight-bootstrap"
New-Item -ItemType Directory -Force $tmp | Out-Null

Write-Host "== Azure context" -ForegroundColor Cyan
$account = Invoke-Tool az @('account', 'show', '-o', 'json') | ConvertFrom-Json
$subId = $account.id
$tenantId = $account.tenantId
$me = Invoke-Tool az @('ad', 'signed-in-user', 'show', '-o', 'json') | ConvertFrom-Json
Write-Host "Subscription: $($account.name) ($subId)"
Write-Host "Admin user:   $($me.userPrincipalName)"

Write-Host "== App registration for GitHub Actions" -ForegroundColor Cyan
$appName = 'sp-claimsight-github'
$appId = Invoke-Tool az @('ad', 'app', 'list', '--display-name', $appName, '--query', '[0].appId', '-o', 'tsv')
if (-not $appId) {
    $appId = Invoke-Tool az @('ad', 'app', 'create', '--display-name', $appName, '--query', 'appId', '-o', 'tsv')
    Write-Host "Created app $appId"
}
$spObjectId = Invoke-Tool az @('ad', 'sp', 'list', '--filter', "appId eq '$appId'", '--query', '[0].id', '-o', 'tsv')
if (-not $spObjectId) {
    $spObjectId = Invoke-Tool az @('ad', 'sp', 'create', '--id', $appId, '--query', 'id', '-o', 'tsv')
}
Write-Host "Service principal object id: $spObjectId"

Write-Host "== Federated credentials (OIDC trust)" -ForegroundColor Cyan
$existing = Invoke-Tool az @('ad', 'app', 'federated-credential', 'list', '--id', $appId, '--query', '[].name', '-o', 'tsv')
# GitHub may send the subject with the plain names (owner/repo) or with permanent IDs
# (owner@<ownerId>/repo@<repoId>), so trust both forms.
$repoInfo = Invoke-Tool gh @('api', "repos/$GitHubRepo") | Out-String | ConvertFrom-Json
$idRepo = "$($repoInfo.owner.login)@$($repoInfo.owner.id)/$($repoInfo.name)@$($repoInfo.id)"
$subjects = @{}
foreach ($form in @(@{ suffix = ''; repo = $GitHubRepo }, @{ suffix = '-id'; repo = $idRepo })) {
    $r = $form.repo
    $subjects["gh-env-dev$($form.suffix)"]  = "repo:${r}:environment:dev"
    $subjects["gh-env-test$($form.suffix)"] = "repo:${r}:environment:test"
    $subjects["gh-env-prod$($form.suffix)"] = "repo:${r}:environment:prod"
    $subjects["gh-pr$($form.suffix)"]       = "repo:${r}:pull_request"
}
foreach ($name in $subjects.Keys) {
    if ($existing -contains $name) { Write-Host "  $name exists"; continue }
    $file = Join-Path $tmp "$name.json"
    @{ name = $name; issuer = 'https://token.actions.githubusercontent.com'; subject = $subjects[$name];
       audiences = @('api://AzureADTokenExchange') } | ConvertTo-Json | Set-Content $file -Encoding ascii
    Invoke-Tool az @('ad', 'app', 'federated-credential', 'create', '--id', $appId, '--parameters', "@$file", '-o', 'none') | Out-Null
    Write-Host "  $name -> $($subjects[$name])"
}

Write-Host "== Subscription roles" -ForegroundColor Cyan
foreach ($role in @('Contributor', 'Role Based Access Control Administrator')) {
    Invoke-Tool az @('role', 'assignment', 'create', '--assignee-object-id', $spObjectId,
        '--assignee-principal-type', 'ServicePrincipal', '--role', $role,
        '--scope', "/subscriptions/$subId", '-o', 'none') | Out-Null
    Write-Host "  $role"
}

Write-Host "== GitHub environments" -ForegroundColor Cyan
$ghUserId = Invoke-Tool gh @('api', 'user', '--jq', '.id')
foreach ($envName in @('dev', 'test')) {
    Invoke-Tool gh @('api', '-X', 'PUT', "repos/$GitHubRepo/environments/$envName", '--silent') | Out-Null
    Write-Host "  $envName"
}
$prodFile = Join-Path $tmp 'prod-env.json'
@{ reviewers = @(@{ type = 'User'; id = [int64]$ghUserId }); deployment_branch_policy = $null } |
    ConvertTo-Json -Depth 5 | Set-Content $prodFile -Encoding ascii
Invoke-Tool gh @('api', '-X', 'PUT', "repos/$GitHubRepo/environments/prod", '--input', $prodFile, '--silent') | Out-Null
Write-Host "  prod (you must approve each production deployment)"

Write-Host "== GitHub repository variables" -ForegroundColor Cyan
$vars = [ordered]@{
    AZURE_CLIENT_ID        = $appId
    AZURE_TENANT_ID        = $tenantId
    AZURE_SUBSCRIPTION_ID  = $subId
    ADMIN_LOGIN            = $me.userPrincipalName
    ADMIN_OBJECT_ID        = $me.id
    CI_PRINCIPAL_OBJECT_ID = $spObjectId
    ALERT_EMAIL            = $AlertEmail
}
foreach ($k in $vars.Keys) {
    Invoke-Tool gh @('variable', 'set', $k, '--body', $vars[$k], '--repo', $GitHubRepo) | Out-Null
    Write-Host "  $k"
}

Remove-Item -Recurse -Force $tmp
Write-Host ""
Write-Host "Done. Next: run the 'Infrastructure' workflow in GitHub Actions (or push a change under infra/)," -ForegroundColor Green
Write-Host "then run scripts/setup/2_configure_environment.ps1 for dev, test and prod." -ForegroundColor Green
