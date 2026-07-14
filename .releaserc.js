module.exports = {
  branches: ['main'],
  ci: true,
  debug: true,
  dryRun: false,
  tagFormat: 'ekyam-${version}', // Custom tag format like ekyam-1.0.1
  preset: 'conventionalcommits',
  verifyConditions: [
    '@semantic-release/changelog',
    '@semantic-release/git',
    '@semantic-release/github'
  ],
  analyzeCommits: [
    {
      path: '@semantic-release/commit-analyzer'
    }
  ],
  generateNotes: [
    {
      path: '@semantic-release/release-notes-generator',
      writerOpts: {
        groupBy: 'type',
        commitGroupsSort: 'title',
        commitsSort: 'header'
      },
      linkCompare: true,
      linkReferences: true
    }
  ],
  prepare: [
    {
      path: '@semantic-release/changelog'
    },
    {
      path: '@semantic-release/git',
      message: 'RELEASE: ekyam-${nextRelease.version}',
      assets: ['CHANGELOG.md']
    }
  ],
  publish: [
    {
      path: '@semantic-release/github'
    }
  ]
};
