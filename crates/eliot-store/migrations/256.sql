UPDATE accepted_definitions SET definition=json_set(json_remove(definition,'$.legacy_account'),'$.route',json((
    SELECT json_group_array(json_remove(
        CASE WHEN value->>'legacy_profile' IS NULL THEN value
             ELSE json_set(value,'$.model','native-default') END,
        '$.legacy_profile','$.verified_version'))
    FROM json_each(definition,'$.route')
))) WHERE kind='routes';

UPDATE agents SET profile_snapshot=json_remove(profile_snapshot,
    '$.capacity_scopes','$.accepted_route_binding.verified_version');
UPDATE task_attempts SET route_binding_json=json_remove(route_binding_json,'$.verified_version');
UPDATE integration_steps SET transport=json_remove(transport,'$.timeout_ms')
WHERE json_type(transport,'$.timeout_ms') IS NOT NULL;

UPDATE accepted_definitions SET definition=json_remove(definition,
    '$.budget','$.gate.deploy','$.gate.budget_extend','$.limits.held_ttl_min',
    '$.limits.claim_ttl_min','$.limits.check_ttl_min','$.limits.review_ttl_min',
    '$.limits.integrate_ttl_min') WHERE kind='workflow';
DROP TRIGGER accepted_definitions_object_insert;
ALTER TABLE accepted_definitions DROP COLUMN codec_version;

UPDATE turns SET outcome=CASE status WHEN 'completed' THEN 'success'
    WHEN 'failed' THEN 'failure' ELSE 'interrupted' END
WHERE state='completed' AND outcome IS NULL;

UPDATE task_admissions SET receipt=json_remove(receipt,'$.attempt.budget_charge')
WHERE method='task.claim' AND json_type(receipt,'$.attempt.budget_charge') IS NOT NULL;
UPDATE task_admissions SET receipt=json_remove(receipt,'$.claim_blocker',
    '$.blocker_transition','$.claim_blockers[0]','$.facts[0].blockers[0]')
WHERE method='task.claim' AND receipt->>'$.claim_blocker.reason'='budget';
UPDATE task_admissions SET receipt=json_set(receipt,'$.request.full_next_child_set',json((
    SELECT json_group_array(json_remove(value,'$.allocation'))
    FROM json_each(receipt,'$.request.full_next_child_set'))))
WHERE json_type(receipt,'$.request.full_next_child_set[0].allocation') IS NOT NULL;

UPDATE goals SET definition=json_remove(definition,'$.check_timeout_ms',
    '$.check_timeout_retry_safe','$.max_rounds','$.check_cwd','$.max_turns',
    '$.max_without_progress','$.cadence_ms','$.policy_scope','$.max_cost','$.escalation');

UPDATE workspaces SET project=a.project FROM agents a
WHERE a.id=workspaces.agent AND workspaces.project=workspaces.repo_path AND a.project<>'';
DROP VIEW organization_membership_source;
CREATE VIEW organization_membership_source AS
    SELECT a.id AS agent, {group} AS project
    FROM agents a LEFT JOIN chat_organization o ON o.agent=a.id;
