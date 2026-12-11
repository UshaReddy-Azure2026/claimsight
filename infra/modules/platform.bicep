// Everything one environment needs, deployed into its own resource group.
param env string
param location string
param sqlLocation string
param suffix string
param tags object
param adminLogin string
param adminObjectId string
param ciPrincipalObjectId string
param alertEmail string
param githubRepo object

var isProd = env == 'prod'
var names = {
  storage: 'stclaimsight${env}${suffix}'
  keyVault: 'kv-claimsight-${env}-${suffix}'
  dataFactory: 'adf-claimsight-${env}-${suffix}'
  databricks: 'dbw-claimsight-${env}'
  databricksManagedRg: 'rg-claimsight-${env}-dbw-managed'
  accessConnector: 'ac-claimsight-${env}'
  sqlServer: 'sqlcs-${env}-${suffix}'
  sqlDb: 'sqldb-claimsight-source'
  logs: 'law-claimsight-${env}'
  actionGroup: 'ag-claimsight-${env}'
}

// Built-in role IDs
var roles = {
  storageBlobDataContributor: 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
  keyVaultSecretsUser: '4633458b-17de-408a-b874-0445c86b69e6'
  keyVaultSecretsOfficer: 'b86a8fe4-44ce-4948-aee5-eccb2c155cd7'
}

// ---------------------------------------------------------------- monitoring
resource logs 'Microsoft.OperationalInsights/workspaces@2023-09-01' = {
  name: names.logs
  location: location
  tags: tags
  properties: {
    sku: { name: 'PerGB2018' }
    retentionInDays: 30
  }
}

resource actionGroup 'Microsoft.Insights/actionGroups@2023-01-01' = {
  name: names.actionGroup
  location: 'global'
  tags: tags
  properties: {
    groupShortName: 'cs-${env}'
    enabled: true
    emailReceivers: [
      {
        name: 'data-team'
        emailAddress: alertEmail
        useCommonAlertSchema: true
      }
    ]
  }
}

// ---------------------------------------------------------------- data lake
resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: names.storage
  location: location
  tags: tags
  kind: 'StorageV2'
  sku: { name: 'Standard_LRS' }
  properties: {
    isHnsEnabled: true
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false // Entra ID only: no account keys anywhere
    supportsHttpsTrafficOnly: true
    accessTier: 'Hot'
  }
}

resource blobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
  properties: {
    deleteRetentionPolicy: { enabled: true, days: isProd ? 14 : 7 }
    containerDeleteRetentionPolicy: { enabled: true, days: isProd ? 14 : 7 }
  }
}

// vendor-drop = where partners deliver files (stands in for SFTP)
// landing     = raw copies made by ADF, partitioned by run date
// lake        = Unity Catalog managed storage for bronze/silver/gold tables
resource containers 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = [
  for c in ['vendor-drop', 'landing', 'lake']: {
    parent: blobService
    name: c
    properties: { publicAccess: 'None' }
  }
]

// ---------------------------------------------------------------- secrets
resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: names.keyVault
  location: location
  tags: tags
  properties: {
    tenantId: subscription().tenantId
    sku: { family: 'A', name: 'standard' }
    enableRbacAuthorization: true
    enableSoftDelete: true
    softDeleteRetentionInDays: 7
    enablePurgeProtection: isProd ? true : null
  }
}

// ---------------------------------------------------------------- source database
resource sqlServer 'Microsoft.Sql/servers@2023-08-01-preview' = {
  name: names.sqlServer
  location: sqlLocation
  tags: tags
  properties: {
    minimalTlsVersion: '1.2'
    publicNetworkAccess: 'Enabled'
    administrators: {
      administratorType: 'ActiveDirectory'
      azureADOnlyAuthentication: true
      login: adminLogin
      sid: adminObjectId
      tenantId: subscription().tenantId
      principalType: 'User'
    }
  }
}

resource sqlAllowAzure 'Microsoft.Sql/servers/firewallRules@2023-08-01-preview' = {
  parent: sqlServer
  name: 'AllowAzureServices'
  properties: {
    startIpAddress: '0.0.0.0'
    endIpAddress: '0.0.0.0'
  }
}

resource sqlDb 'Microsoft.Sql/servers/databases@2023-08-01-preview' = {
  parent: sqlServer
  name: names.sqlDb
  location: sqlLocation
  tags: tags
  sku: { name: 'GP_S_Gen5', tier: 'GeneralPurpose', family: 'Gen5', capacity: 1 }
  properties: {
    autoPauseDelay: 60
    minCapacity: json('0.5')
    useFreeLimit: true // Azure SQL free offer: pauses instead of billing when the monthly free amount is used
    freeLimitExhaustionBehavior: 'AutoPause'
  }
}

// ---------------------------------------------------------------- processing
resource accessConnector 'Microsoft.Databricks/accessConnectors@2024-05-01' = {
  name: names.accessConnector
  location: location
  tags: tags
  identity: { type: 'SystemAssigned' }
  properties: {}
}

resource databricks 'Microsoft.Databricks/workspaces@2024-05-01' = {
  name: names.databricks
  location: location
  tags: tags
  sku: { name: 'premium' } // premium is required for Unity Catalog
  properties: {
    managedResourceGroupId: '${subscription().id}/resourceGroups/${names.databricksManagedRg}'
  }
}

// ---------------------------------------------------------------- orchestration
var adfRepo = empty(githubRepo) || empty(githubRepo.?accountName ?? '') ? null : {
  type: 'FactoryGitHubConfiguration'
  accountName: githubRepo.accountName
  repositoryName: githubRepo.repositoryName
  collaborationBranch: githubRepo.collaborationBranch
  rootFolder: githubRepo.rootFolder
}

resource dataFactory 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: names.dataFactory
  location: location
  tags: tags
  identity: { type: 'SystemAssigned' }
  properties: {
    publicNetworkAccess: 'Enabled'
    repoConfiguration: adfRepo
  }
}

resource adfDiagnostics 'Microsoft.Insights/diagnosticSettings@2021-05-01-preview' = {
  name: 'to-log-analytics'
  scope: dataFactory
  properties: {
    workspaceId: logs.id
    logAnalyticsDestinationType: 'Dedicated'
    logs: [
      { category: 'PipelineRuns', enabled: true }
      { category: 'ActivityRuns', enabled: true }
      { category: 'TriggerRuns', enabled: true }
    ]
    metrics: [{ category: 'AllMetrics', enabled: true }]
  }
}

resource adfFailureAlert 'Microsoft.Insights/metricAlerts@2018-03-01' = {
  name: 'alert-adf-pipeline-failed-${env}'
  location: 'global'
  tags: tags
  properties: {
    description: 'A ClaimSight pipeline run failed in ${env}.'
    severity: isProd ? 1 : 3
    enabled: true
    scopes: [dataFactory.id]
    evaluationFrequency: 'PT15M'
    windowSize: 'PT1H'
    criteria: {
      'odata.type': 'Microsoft.Azure.Monitor.SingleResourceMultipleMetricCriteria'
      allOf: [
        {
          name: 'failed-runs'
          criterionType: 'StaticThresholdCriterion'
          metricName: 'PipelineFailedRuns'
          metricNamespace: 'Microsoft.DataFactory/factories'
          operator: 'GreaterThan'
          threshold: 0
          timeAggregation: 'Total'
        }
      ]
    }
    actions: [{ actionGroupId: actionGroup.id }]
  }
}

// ---------------------------------------------------------------- access (RBAC)
resource adfOnStorage 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(storage.id, dataFactory.id, roles.storageBlobDataContributor)
  scope: storage
  properties: {
    principalId: dataFactory.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.storageBlobDataContributor)
  }
}

resource connectorOnStorage 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(storage.id, accessConnector.id, roles.storageBlobDataContributor)
  scope: storage
  properties: {
    principalId: accessConnector.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.storageBlobDataContributor)
  }
}

resource adminOnStorage 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(storage.id, adminObjectId, roles.storageBlobDataContributor)
  scope: storage
  properties: {
    principalId: adminObjectId
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.storageBlobDataContributor)
  }
}

// CI needs data access to upload test files and check results (not in prod)
resource ciOnStorage 'Microsoft.Authorization/roleAssignments@2022-04-01' = if (!empty(ciPrincipalObjectId) && !isProd) {
  name: guid(storage.id, ciPrincipalObjectId, roles.storageBlobDataContributor)
  scope: storage
  properties: {
    principalId: ciPrincipalObjectId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.storageBlobDataContributor)
  }
}

resource adfOnKeyVault 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(keyVault.id, dataFactory.id, roles.keyVaultSecretsUser)
  scope: keyVault
  properties: {
    principalId: dataFactory.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.keyVaultSecretsUser)
  }
}

resource adminOnKeyVault 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(keyVault.id, adminObjectId, roles.keyVaultSecretsOfficer)
  scope: keyVault
  properties: {
    principalId: adminObjectId
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.keyVaultSecretsOfficer)
  }
}

output storageAccount string = storage.name
output dataFactory string = dataFactory.name
output dataFactoryPrincipalId string = dataFactory.identity.principalId
output databricksUrl string = 'https://${databricks.properties.workspaceUrl}'
output accessConnectorId string = accessConnector.id
output sqlServerFqdn string = sqlServer.properties.fullyQualifiedDomainName
output keyVault string = keyVault.name
