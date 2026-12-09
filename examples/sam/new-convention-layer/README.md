# New Relic Lambda: the new convention

The new convention changes one thing: **the layer name**.

You still set up the function the same way as before: the New Relic wrapper is the
`Handler`, and `NEW_RELIC_LAMBDA_HANDLER` names your own handler. What is new is how you
pick the layer. Instead of a layer name for each runtime version, you use one layer name
for the language, for any runtime version.

## What changes from the old convention

| | Old convention | New convention |
|---|---|---|
| Layer name | a different name for each runtime version (for example `NewRelicNodeJS22X`) | one name for the language (for example `NewRelicNodeJS`) |
| Moving to a newer runtime version | switch to a different layer name | keep the same layer, change `Runtime` |

Everything else in the template stays as it was.

### Example: Node 22 and Node 24

**Before**, each runtime needed its own layer:

- Node 22: `arn:aws:lambda:<aws-region>:451483290750:layer:NewRelicNodeJS22X:120`
- Node 24: `arn:aws:lambda:<aws-region>:451483290750:layer:NewRelicNodeJS24X:67`

**Now**, both runtimes use the same layer:

- Node 22 and Node 24: `arn:aws:lambda:<aws-region>:451483290750:layer:NewRelicNodeJS:49`

In a SAM template the layer is one line, shared by every function:

```yaml
Layers:
  - !Sub arn:${AWS::Partition}:lambda:${AWS::Region}:451483290750:layer:NewRelicNodeJS:49
```

To move a function from Node 22 to Node 24, change `Runtime` only. The layer stays the same.

## Building and deploying

### Prerequisites

- The [AWS CLI v2](https://docs.aws.amazon.com/cli/latest/userguide/install-cliv2.html)
- [Docker](https://docs.docker.com/get-docker/)
- The [AWS SAM CLI](https://docs.aws.amazon.com/serverless-application-model/latest/developerguide/serverless-sam-cli-install.html)
- [newrelic-lambda](https://github.com/newrelic/newrelic-lambda-cli#installation) CLI tool

Make sure you've run the `newrelic-lambda integrations install` command in your
AWS Region, and included the `--enable-license-key-secret` flag.

### Set up the function

In your SAM template:

1. Set `Handler` to the New Relic wrapper for your runtime, as before.
2. Add the New Relic layer for your language to `Layers`, using the new layer name.
3. Set these environment variables, as before:

```yaml
Environment:
  Variables:
    NEW_RELIC_ACCOUNT_ID: <Your-New-Relic-Account-ID>
    NEW_RELIC_LAMBDA_HANDLER: <your own handler>
```

The license key comes from the secret that `newrelic-lambda integrations install`
created. If you don't use that secret, also set `NEW_RELIC_LICENSE_KEY`.

Optional: `NEW_RELIC_EXTENSION_LOG_LEVEL` (for example `DEBUG`),
`NEW_RELIC_EXTENSION_SEND_EXTENSION_LOGS` and `NEW_RELIC_EXTENSION_SEND_FUNCTION_LOGS`.

See `node-example/template.yaml` for a complete template.

### Deploy

```bash
sam build
sam deploy --guided
```

Then invoke the function and look for it in New Relic. If you see its events there,
the telemetry path is connected.

## Cleanup

```bash
sam delete --stack-name <your-stack-name>
```
