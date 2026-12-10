// Parameters for the prod environment. Values that differ per person/tenant come
// from environment variables set by the GitHub workflow (repository variables).
using '../main.bicep'

param env = 'prod'
param adminLogin = readEnvironmentVariable('ADMIN_LOGIN', 'set-me')
param adminObjectId = readEnvironmentVariable('ADMIN_OBJECT_ID', '00000000-0000-0000-0000-000000000000')
param ciPrincipalObjectId = readEnvironmentVariable('CI_PRINCIPAL_OBJECT_ID', '')
param alertEmail = readEnvironmentVariable('ALERT_EMAIL', 'alerts@example.com')
param githubRepo = {
  accountName: readEnvironmentVariable('GITHUB_OWNER', '')
  repositoryName: readEnvironmentVariable('GITHUB_REPO_NAME', '')
  collaborationBranch: 'main'
  rootFolder: '/adf'
}
