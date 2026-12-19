# Postmortem INC-2417: Bad Config Push Disabled Search Ranking

Date: 2026-06-02. Duration: 2 hours 10 minutes. Severity: SEV-2. Author: Search team.

## Summary

A configuration change set `ranking.model_version` to a model that did not exist in the model registry. Search pods fell back to unranked results sorted by insertion time. Search conversion dropped 18% until the change was reverted.

## Detection

The problem was not detected by alerts. A merchant reported it through support 95 minutes after the push. Our dashboards tracked error rates, and the fallback path returned HTTP 200, so no error-rate alert fired.

## Root cause

The central config service accepted any string for `ranking.model_version`. There was no validation against the model registry, and changes rolled out to 100% of pods at once instead of following the staged rollout used for code deploys.

## Lessons learned

- A silent fallback can hide a total loss of functionality. Fallbacks need their own metrics and alerts.
- Configuration is code and needs the same safety rails: validation, canarying and fast rollback.

## Action items

1. Validate `ranking.model_version` against the model registry before accepting the change. Status: done.
2. Roll out config changes progressively: 1% of pods, then 10%, then 50%, then 100%, with a 10 minute bake time at each stage. Status: done.
3. Emit the metric `search_ranking_fallback_total` and alert when the fallback rate exceeds 1%. Status: done.
4. Add a one-click config revert button to the config console. Status: planned for Q3.
