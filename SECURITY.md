# Security policy

## Reporting a vulnerability

Please keep vulnerability details out of public issues, pull requests and discussions. Use **Report a security finding** under **Responsible disclosure** at the [Intuit Security Center](https://security.intuit.com/contact-us).

Include the affected commit or version, runtime configuration, expected behavior, impact and a minimal reproduction using synthetic data. Remove credentials, personal data and private service addresses from logs and examples.

## Supported versions

Report findings against the latest code on `main`. The project has no separate maintenance branches.

## Running Foundry

Read the [deployment boundaries](README.md#deployment-boundaries) before exposing a server to other users. Keep the local development identity on loopback, restrict who can register modules and workflows, and isolate previews from sensitive origins.
