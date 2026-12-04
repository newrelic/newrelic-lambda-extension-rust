# New Relic Lambda: the new convention

The new convention is the simple way to instrument a Lambda function with New Relic,
for any runtime. You keep your function exactly as you wrote it. There is no wrapper
file and no handler to replace. You add the New Relic layer by its name, and you tell
New Relic the name of your handler in an environment variable.

## What changes from the old convention

| | Old convention | New convention |
|---|---|---|
| `Handler` in the template | the New Relic wrapper for your runtime | your own handler, unchanged |
| Where your handler's name goes | built into the wrapper setup | the `NEW_RELIC_LAMBDA_HANDLER` environment variable |
| Layer | a different layer name for each runtime version | one layer name for the language |
| Moving to a newer runtime version | switch to a different layer name | keep the same layer, change `Runtime` |
| Account ID | a template parameter | the `NEW_RELIC_ACCOUNT_ID` environment variable |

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

1. Add the New Relic layer for your language, by its name, to `Layers`.
2. Leave `Handler` pointing at your own handler.
3. Set these environment variables:

```yaml
Environment:
  Variables:
    NEW_RELIC_ACCOUNT_ID: <Your-New-Relic-Account-ID>
    NEW_RELIC_LAMBDA_HANDLER: <your own handler>   # same value as Handler
```

The license key comes from the secret that `newrelic-lambda integrations install`
created. If you don't use that secret, also set `NEW_RELIC_LICENSE_KEY`.

Optional: `NEW_RELIC_EXTENSION_LOG_LEVEL` (for example `DEBUG`),
`NEW_RELIC_EXTENSION_SEND_EXTENSION_LOGS` and `NEW_RELIC_EXTENSION_SEND_FUNCTION_LOGS`.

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
