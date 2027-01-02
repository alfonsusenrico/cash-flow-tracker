# Serve several notification results in one request

Approved by the owner on 2027-01-02. Written on 2027-01-02. Server side of the companion change `check-answers-before-asking`.

## Why
The companion can only ask about one notification at a time. With several open questions it makes one request after another, which the owner sees as items settling one by one.

## Expected Outcome
The companion learns the state of all its open items in one short request.

## What Changes
`POST /api/ingest/notifications/results` takes up to 100 event ids and returns each result in the form the single request already uses. Ids that do not exist or belong to another owner come back as missing.

## Non-goals
Push messages, changes to the single request, and changes to what a result contains.

## Capabilities
Modified: `notification-ingestion`. No project capability is added.

## Impact
One endpoint and its OpenAPI entry. No migration.
