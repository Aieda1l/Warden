# Warden

Slack attendance signups backed by DynamoDB and Google Sheets, deployed with Serverless Framework on AWS Lambda.

## Setup and deployment

Use Python 3.11, `pip install -r requirements.txt`, and `npm ci`. On Windows or macOS, run Docker when packaging so Lambda gets Linux-compatible dependencies. Set `SLACK_BOT_TOKEN` and `SLACK_SIGNING_SECRET` in your deployment environment. The default stage is `dev` and the default timezone is `America/Los_Angeles` (override with the Serverless `timezone` parameter if needed).

Before deploying this version, store the Google service-account JSON in AWS Secrets Manager. The secret name must be `warden/<stage>/google-service-account` in `us-west-2`; for example, for `dev`:

```powershell
aws secretsmanager create-secret --name warden/dev/google-service-account --secret-string file://service_account.json --region us-west-2
```

Use `put-secret-value` instead if the secret already exists. Share the attendance spreadsheet with the service account. Do not commit or package the JSON file. If a previous deployment contained the key, rotate it and remove old deployment artifacts according to your retention policy. For local development only, the app can read the ignored `service_account.json` file when the secret ID is unset.

Deploy the updated infrastructure with `npx serverless deploy --stage dev` when ready. It adds the asynchronous worker, scoped invocation/secret-read permissions, and DynamoDB TTL. Existing message references remain readable until their expiration.

## Verification

Run `python -m unittest discover -s tests -v` for offline regression tests. A deployment smoke test should verify Slack event delivery, the admin connection test, and one signup/cancellation against a test spreadsheet.

Slack and Lambda may retry events. DynamoDB conditionally claims each external effect (sheet append, alert, or post) before issuing it. Completed effects are not repeated. Explicit rate limits on attendance effects can be retried. If an external write has an uncertain outcome, the claim is retained and logged to avoid duplicates; reconcile failed or unfinished `EFFECT` records with the spreadsheet or Slack before replaying. Claims and message references expire after 14 days.
