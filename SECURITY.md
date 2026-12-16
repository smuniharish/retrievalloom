# Security policy

Thank you for helping keep RetrievalLoom and its users safe. This policy
explains how to report a vulnerability privately.

## Affected versions

Include the affected release version or commit in your report. If possible,
note whether the issue also affects the latest release. Contact us privately to
ask about a fix for an older release.

## Reporting a vulnerability

Please report suspected vulnerabilities privately to
samamuniharish@gmail.com. Include a clear description, affected versions,
reproduction steps, potential impact, and any suggested mitigation. Do not
include credentials or sensitive production data.

You will receive an acknowledgment, an assessment of the impact, and
coordination on disclosure where possible. Please do not publish details until
a fix or mitigation is available.

## Deployment guidance

RetrievalLoom stores your documents, their chunks, graph data and retrieval
provenance in the metadata store and index backends you configure. As the
deployer, you are responsible for:

- deriving permitted `Scope` values (tenant, namespace, collection) from
  authenticated identity and configuring an access policy for shared deployments;
- protecting the metadata database file, index directories, and vector store
  with access control, encryption at rest, backups, and retention suited to the
  data;
- keeping vector store API keys and connection strings out of source control;
- loading only trusted model weights in their embedding, reranker, and NLI
  adapters; and
- reviewing the security and data-handling terms of external services.

See the [security page](docs/security.md) for what the library enforces and
what it leaves to the deployment.

## Security changes

When you contribute, document security-relevant changes to tenant isolation,
stored data, logging, and failure modes, and add focused tests.
