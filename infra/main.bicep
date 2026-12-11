// ClaimSight platform - one resource group per environment (dev, test, prod).
// Deploy with:
//   az deployment sub create -n claimsight-<env> -l eastus -p infra/params/<env>.bicepparam
targetScope = 'subscription'

@allowed(['dev', 'test', 'prod'])
param env string

param location string = 'eastus'

@description('Region for Azure SQL. Separate because some regions stop accepting new SQL servers on free/trial subscriptions.')
param sqlLocation string = 'centralus'

@description('Short suffix that keeps globally-unique names unique (storage, ADF, Key Vault, SQL).')
@maxLength(6)
param suffix string = '2026'

@description('Display name of the Entra user or group that administers SQL and can browse storage.')
param adminLogin string

@description('Object ID of that same Entra user or group.')
param adminObjectId string

@description('Object ID of the GitHub Actions service principal (gets data access for tests).')
param ciPrincipalObjectId string = ''

@description('Where failure alerts are emailed.')
param alertEmail string

@description('GitHub repo for ADF Studio authoring. Only applied to dev.')
param githubRepo object = {}

var tags = {
  project: 'claimsight'
  environment: env
  managedBy: 'bicep'
}

resource rg 'Microsoft.Resources/resourceGroups@2024-03-01' = {
  name: 'rg-claimsight-${env}'
  location: location
  tags: tags
}

module platform 'modules/platform.bicep' = {
  scope: rg
  name: 'platform-${env}'
  params: {
    env: env
    location: location
    sqlLocation: sqlLocation
    suffix: suffix
    tags: tags
    adminLogin: adminLogin
    adminObjectId: adminObjectId
    ciPrincipalObjectId: ciPrincipalObjectId
    alertEmail: alertEmail
    githubRepo: env == 'dev' ? githubRepo : {}
  }
}

output resourceGroup string = rg.name
output storageAccount string = platform.outputs.storageAccount
output dataFactory string = platform.outputs.dataFactory
output dataFactoryPrincipalId string = platform.outputs.dataFactoryPrincipalId
output databricksUrl string = platform.outputs.databricksUrl
output accessConnectorId string = platform.outputs.accessConnectorId
output sqlServerFqdn string = platform.outputs.sqlServerFqdn
output keyVault string = platform.outputs.keyVault
